# Qərar jurnalı — `R-qsan-`

**Tələbə:** Reqsane Tagiyeva · **ID:** M2026201136

Fərdi data parametrləri (generator formulası):
`n_zones = 120 + 2026201136 % 80 = 136`,
`hot_share = 0.35 + (2026201136 % 30) / 100 = 0.61`,
yəni təxminən 61 % gediş tək "hot" zonaya düşür (zona nömrəsi `gen_w5.py`
işlədiləndə `rng.integers(1, 137)` ilə müəyyən olunur, hesabat §4b-də yazılır).

---

## Qərar 1 — Partition açarı və partition sayı

**Qərar:** `trips_2026201136/` Parquet fayllarını birbaşa oxuyuruq; başlanğıc
partition sayını `rdd.getNumPartitions()` ilə qeyd edirik, aqreqasiya mərhələsi
üçün `spark.sql.shuffle.partitions = 8` seçirik (`local[*]`, nüvə sayına uyğun),
hot-zona testində isə task müddətlərini aydın görmək üçün 8 saxlayırıq.
Data lake yazarkən isə açar kimi **`day = to_date(pickup_ts)`** seçirik.

**Rədd edilən alternativ:** `spark.sql.shuffle.partitions = 200` (Spark default) və
`repartition("pickup_zone")` ilə əvvəlcədən bölmək.

**Səbəb:** 200 partition təxminən 5–6 milyon sətir və tək maşın üçün çoxlu kiçik
task, scheduler/metadata overheadi yaradır; `pickup_zone` üzrə repartition isə
61 % gedişi yenə bir partition-a yığdığından skew-ı həll etmir, əksinə
pahalı shuffle əlavə edir. `day` açarı isə sorğuların əksəriyyətində
(günlük hesabat) `PartitionFilters` ilə fayl oxumanı azaldır.

## Qərar 2 — Join strategiyası: `F.broadcast(zones)`

**Qərar:** `zones_2026201136.csv` (136 sətir, bir neçə KB) `F.broadcast()` ilə
broadcast edilir → fiziki planda `BroadcastHashJoin`, `BuildRight`.

**Rədd edilən alternativ:** Adi `SortMergeJoin` (`autoBroadcastJoinThreshold=-1`,
AQE söndürülmüş), həmçinin `zones`-u böyük `trips` tərəfində broadcast etmək.

**Səbəb:** Kiçik ölçülü cədvəlin hər executor-a kopyalanması xərcsizdir və
`trips` tərəfinin shuffle/sort edilməsinin qarşısını alır. Ölçmələr
(`REPORT.md` §3) broadcast variantın daha sürətli olduğunu göstərir.
`trips` tərəfini broadcast etmək isə 5–6 milyon sətiri hər executor-a
göndərərək OOM riski yaradar.

## Qərar 3 — Skew həlli: 2 mərhələli salting (`trip_id % 16`)

**Qərar:** `groupBy("pickup_zone").count()` əvəzinə
`salt = trip_id % 16` əlavə edib
`stage1 = groupBy("pickup_zone", "salt").count()` →
`stage2 = groupBy("pickup_zone").sum("part_count")` icra edirik.
`trip_id` generator tərəfindən `np.arange(n) + month*10_000_000` kimi ardıcıl
verildiyi üçün modulo 16 bucket-a bərabər paylanır və deterministikdir.

**Rədd edilən alternativlər:**
1. Salting etmədən adi `groupBy("pickup_zone")` (AQE on/off).
2. Python UDF ilə təsadüfi salt (`rand()` əvəzinə UDF).
3. Hot zonu ayrıca filtrləyib `union` etmək.

**Səbəb:** AQE skew-join optimallaşdırması `groupBy` aqreqasiyasındakı tək
straggler task-ı avtomatik bölmür; hot zona ~61 % yük daşıdığı üçün bir task
bütün digər task-lardan dəfələrlə uzun çəkir. 16 salt bucket hot zonu 16
qısa task-a bölür, nəticə isə iki mərhələnin cəmi ilə eyni qalır
(`REPORT.md` §4f-də `same=True` yoxlanılır). UDF əvəzinə daxili `%` və ya
`F.floor(F.rand()*16)` istifadəsi JVM-də işləyir və seriyalaşdırma xərci
yaratmır; deterministik modulo isə təkrar icrada eyni nəticə verir.
Ayrıca `union` isə kodu mürəkkəbləşdirir və hot zona nömrəsini hardcoded
etməyi tələb edir.

## Qərar 4 — Təmizləmə qaydası (UDF yox)

**Qərar:** `fare > 0` və `distance_km > 0` filtri; `payment_norm = upper(trim(payment))`.
**Rədd edilən alternativ:** Python UDF (`@udf`) ilə sətir təmizləməsi.
**Səbəb:** Spark daxili funksiyaları (`F.trim`, `F.upper`, `F.col`) JVM-də
vectorlaşdırılmış icra olunur və Python–JVM seriyalaşdırması aparmır;
tapşırıqda UDF açıqca qadağandır.
