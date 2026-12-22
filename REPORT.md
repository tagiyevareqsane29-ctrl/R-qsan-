# Hesabat — Həftə 5: PySpark, skew və data lake

**Ad, soyad:** Reqsane Tagiyeva
**Tələbə ID:** M2026201136 (`<ID>` = `2026201136`)
**Qrup:** M656a
**GitHub repo:** `R-qsan-` — https://github.com/tagiyevareqsane29-ctrl/R-qsan-
**İcra tarixi / saatı:** `<DOLDUR: date çıxışı>`
**Terminal istifadəçisi (`whoami`):** `<DOLDUR: whoami çıxışı>`

## Kompüter məlumatları (bütün müddətlər burada ölçülüb)

| Parametr | Dəyər |
|---|---|
| CPU modeli | `<DOLDUR: w5_solution.py ilk sətirlər / msinfo32>` |
| Nüvə sayı (`os.cpu_count()`) | `<DOLDUR>` |
| RAM (GB) | `<DOLDUR>` |
| OS / Python / PySpark / Java versiyası | `<DOLDUR: python -c "import pyspark,sys,platform;print(...)" və java -version>` |
| Spark rejimi | `local[*]`, `SparkSession.appName = w5_2026201136` |

Sübut görüntüləri: `screenshots/terminal_whoami_date.png`,
`screenshots/spark_ui_appname.png`.

---

## 1. Hazırlıq

`python gen_w5.py 2026201136` → `trips_2026201136/` (3 Parquet faylı) və
`zones_2026201136.csv`. ID-yə görə: `n_zones = 120 + 2026201136 % 80 = 136`,
`hot_share = 0.35 + (2026201136 % 30)/100 = 0.61`.

| Göstərici | Nəticə |
|---|---|
| Sxem (`trips.printSchema()`) | `<DOLDUR: trip_id long, pickup_ts timestamp, pickup_zone long, distance_km double, fare double, payment string>` |
| Ümumi sətir sayı | `<DOLDUR: [TIME] 1a>` |
| Başlanğıc partition sayı (`rdd.getNumPartitions()`) | `<DOLDUR: 1b>` |
| Zona sayı (`zones.csv`) | 136 |

Partition paylanması (`F.spark_partition_id()`): `<DOLDUR: 1d — 1–2 cümlə>`.

## 2. Təmizləmə (Python UDF istifadə edilməyib)

| Problem | Say | Seçilmiş qayda |
|---|---|---|
| `fare <= 0` (generator tərəfindən ~0.2% mənfi əlavə olunub) | `<DOLDUR: 2a>` | `fare > 0` saxlanılır, qalan sətirlər atılır |
| `distance_km <= 0` | `<DOLDUR: 2b>` | `distance_km > 0` saxlanılır |
| `payment` yazılış fərqi (`"card"` və `"CARD "`) | `<DOLDUR: 2c>` | `upper(trim(payment))` — daxili Spark funksiyaları, UDF yox |

Təmizlənmiş sətir sayı: `<DOLDUR: 2d>`; silinən: `<DOLDUR: 2f>`.
Normallaşdırılmış ödəniş dəyərləri: `<DOLDUR: 2e>`.

## 3. Join və aqreqasiya (rayon × gün)

Broadcast join: `clean.join(F.broadcast(zones), ...)`.
`explain("formatted")` çıxışında join tipi: **`<DOLDUR: BroadcastHashJoin / BroadcastNestedLoopJoin — 3a-dan>`**
(screenshot: `screenshots/explain_broadcast_join.png`).
Spark SQL varianı: `w5_solution.py` §3e (`SELECT z.district, t.day, ...`).

| Variant | Join tipi (`explain`) | Müddət |
|---|---|---|
| `broadcast(zones)` | `<DOLDUR>` | `<DOLDUR: 3b>` s |
| Broadcast-sız (`autoBroadcastJoinThreshold=-1`, AQE off) | `<DOLDUR: SortMergeJoin>` | `<DOLDUR: 3h>` s |

Nəticə: `<DOLDUR: 3c>` rayon × gün sətiri; sürətlənmə `<DOLDUR: 3i>` dəfə.
Səbəb: `zones.csv` 136 sətir = bir neçə KB, hər executor-a kiçik broadcast
kopyası göndərilir, shuffle və sort aradan qalxır.

## 4. Skew analizi və salting həlli

`groupBy("pickup_zone").count()` (AQE söndürülüb ki, straggler task-lar görünsün):

| Göstərici | Nəticə |
|---|---|
| Hot zona (`pickup_zone`) | `<DOLDUR: 4b>` |
| Hot zonun gediş sayı | `<DOLDUR: 4b>` |
| Ümumi sətirlərdə payı | `<DOLDUR: 4b>` % (nəzəri ≈ 61.3 %, çünki `hot_share = 0.61`) |
| Spark UI task müddətləri | `<DOLDUR: 1 uzun task (~... s), qalan task-lar (~... s)>` |
| Screenshot | `screenshots/spark_ui_skew_tasks.png` |

Salting (iki mərhələli aqreqasiya, `SALT_BUCKETS = 16`):
`stage1 = groupBy("pickup_zone", salt).count()` →
`stage2 = groupBy("pickup_zone").sum("part_count")`,
burada `salt = trip_id % 16` (deterministik, UDF yox).

| Variant | Müddət |
|---|---|
| Adi `groupBy("pickup_zone")` | `<DOLDUR: 4a>` s |
| Salting (2 mərhələ) | `<DOLDUR: 4e>` s |

Nəticələrin bərabərliyi yoxlanılıb: `<DOLDUR: 4f — same=True, 136 zona>`.
Sürətlənmə: `<DOLDUR: 4g>` dəfə. İzah: hot zona 16 salt bucket-a bölünür,
bir straggler task əvəzinə 16 qısa task icra olunur.

## 5. Performans parametrləri

| Eksperiment | Parametr | Müddət |
|---|---|---|
| Rayon üzrə aqreqasiya | `spark.sql.shuffle.partitions = 200` | `<DOLDUR: 5a/200>` s |
| Rayon üzrə aqreqasiya | `spark.sql.shuffle.partitions = 8` | `<DOLDUR: 5a/8>` s |
| İki fərqli aqreqasiya | `cache()` yox | `<DOLDUR: 5b>` s |
| İki fərqli aqreqasiya | `cache()` var (+ materializasiya) | `<DOLDUR: 5c>` s |

Əsaslandırma: `<DOLDUR: 200 çox kiçik task → scheduler overhead; 8 local[*] üçün
nüvə sayına yaxın, overhead azdır; cache eyni DataFrame təkrar istifadə olunduqda
disk/parquet oxumasını bir dəfəyə endirir, lakin əlavə RAM tutur>`.

## 6. Data lake

Yazma: `district_day.write.partitionBy("day").parquet("lake/district_day")`
(`<DOLDUR: 6a>` s).

| Göstərici | Nəticə |
|---|---|
| Gün qovluğu sayı (`day=YYYY-MM-DD`) | `<DOLDUR: 6b>` |
| Ümumi Parquet faylı sayı | `<DOLDUR: 6b>` |
| Bir gün filtrində partition pruning | `<DOLDUR: 6d — PartitionFilters: [isnotnull(day), (day = ...)]>` |

Screenshot: `screenshots/explain_partition_pruning.png`.

**Spark lazım idimi, yoxsa DuckDB kifayət edərdi?**
Ölçmə: DuckDB eyni Parquet fayllarında `fare > 0` aqreqasiyası = `<DOLDUR: 6f>` s.
Nəticə / öz ölçmənizlə əsaslandırma: `<DOLDUR: məs. 5–6 milyon sətir və tək
maşında birdəfəlik aqreqasiya üçün DuckDB kifayət edir və sürətlidir; lakin
skew həlli (salting), broadcast/sort merge join planları, Spark UI və
böyükmiqyaslı paylanmış işləmə tələb olunduğu üçün bu tapşırıqda Spark istifadə
olundu>`.

## Maraqlı məsləhətlər (ən azı ikisi sınanıb)

1. `df.explain("formatted")` — `<DOLDUR: bir cümlə: nə öyrəndiniz>`.
2. `F.spark_partition_id()` — `<DOLDUR: bir cümlə>`.
3. `setJobDescription(...)` — `<DOLDUR: bir cümlə, əgər istifadə etdiniz>`.
4. AQE-ni söndürmək (`spark.sql.adaptive.enabled=false`) — `<DOLDUR: bir cümlə>`.
5. DuckDB ilə müqayisə — `<DOLDUR: bir cümlə>`.

## Şifahi müdafiəyə hazırlıq (5 dəq)

Müəllim fiziki planınızdan bir hissəni göstərib izah istəyəcək və bir parametri
dəyişməyi tələb edəcək. Aşağıdakıları izah edə bilməlisiniz:

- Niyə `broadcast(zones)`? `zones` kiçik olduğu üçün `BroadcastHashJoin`, əks halda `SortMergeJoin`.
- Niyə `salting`? 61 % paylı hot zona bir task-a yığılır; 16 bucket yükü bölüşdürür.
- `spark.sql.shuffle.partitions` dəyişərsə nə olur? Task sayı və overhead dəyişir.
- `partitionBy("day")` nə üçün? `PartitionFilters` ilə oxunacaq fayl sayını azaldır.
- Niyə Python UDF yox? Daxili Spark funksiyaları JVM-də optimallaşdırılır, UDF isə
  seriyalaşdırma xərci yaradır.
