# w5_solution.py — Həftə 5 fərdi tapşırıq (ID: M2026201136 / 2026201136)
# İşlətmə: python w5_solution.py > results.txt
# Spark UI: http://localhost:4040  (sessiya adı: w5_2026201136)

import os
import platform
import time
from datetime import datetime

import ctypes
from pyspark.sql import SparkSession, functions as F

SID = "2026201136"
STUDENT = "Reqsane Tagiyeva"
TRIPS = f"trips_{SID}"
ZONES = f"zones_{SID}.csv"
LAKE = "lake/district_day"
SALT_BUCKETS = 16  # skew həlli üçün duz sayı (4-cü addımda əsaslandırılır)


def ram_gb():
    """Kompüterin fiziki RAM-ı (GB). Windows üçün Win32 API, Linux üçün /proc/meminfo."""
    try:
        if os.name == "nt":
            class MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]
            st = MEMORYSTATUSEX()
            st.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
            ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(st))
            return round(st.ullTotalPhys / (1024 ** 3), 2)
        with open("/proc/meminfo", encoding="utf-8") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    return round(int(line.split()[1]) / (1024 ** 2), 2)
    except Exception as e:
        return f"məlum deyil ({e})"
    return "məlum deyil"


def time_it(label, fn):
    """Əməliyyatı ölçür və nəticəni qaytarır (bütün ölçmələr bu kompüterdə aparılır)."""
    t0 = time.perf_counter()
    res = fn()
    sec = time.perf_counter() - t0
    print(f"[TIME] {label}: {sec:.2f} s")
    return res, sec


def section(title):
    print("\n" + "=" * 78)
    print(title)
    print("=" * 78)


def main():
    print(f"Tələbə: {STUDENT} | ID: M{SID}")
    print(f"Tarix: {datetime.now().isoformat(timespec='seconds')} | Host: {platform.node()}")
    print(f"CPU nüvə sayı (os.cpu_count): {os.cpu_count()} | CPU: {platform.processor()}")
    print(f"RAM: {ram_gb()} GB")

    spark = (
        SparkSession.builder
        .appName(f"w5_{SID}")          # MÜƏLLİM Spark UI-da bu adı yoxlayır
        .master("local[*]")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print("SparkSession appName:", spark.sparkContext.appName)
    print("Spark version:", spark.version)
    print("Spark UI: http://localhost:4040")

    # ------------------------------------------------------------------ 1. Hazırlıq
    section("1. HAZIRLIQ — datanın oxunması, sxem, sətir və partition sayı")
    spark.sparkContext.setJobDescription("1 - hazirliq: oxuma ve sxem")
    trips = spark.read.parquet(TRIPS)
    zones = spark.read.csv(ZONES, header=True, inferSchema=True)
    print("trips sxemi:")
    trips.printSchema()
    print("zones sxemi:")
    zones.printSchema()

    total_rows, _ = time_it("1a ümumi sətir sayı (count)", lambda: trips.count())
    num_parts = trips.rdd.getNumPartitions()
    print(f"1b trips başlanğıc partition sayı (rdd.getNumPartitions): {num_parts}")
    print(f"1c zona sayı (zones.csv): {zones.count()}")

    # Məsləhət: F.spark_partition_id() ilə sətirlərin partition paylanması
    part_dist = (
        trips.withColumn("pid", F.spark_partition_id())
        .groupBy("pid").count().orderBy("pid").collect()
    )
    print("1d partition üzrə sətir paylanması (ilk 10 partition):",
          [(r["pid"], r["count"]) for r in part_dist[:10]])

    # ------------------------------------------------------------------ 2. Təmizləmə
    section("2. TƏMİZLƏMƏ — etibarsız gedişlər və ödəniş yazılışları (Python UDF YOX)")
    spark.sparkContext.setJobDescription("2 - temizleme")
    bad_fare = trips.filter(F.col("fare") <= 0)
    bad_dist = trips.filter(F.col("distance_km") <= 0)
    bad_payment_raw = trips.groupBy("payment").count().orderBy(F.desc("count")).collect()
    print("2a fare <= 0 (mənfi gəlir) sayı:", bad_fare.count())
    print("2b distance_km <= 0 sayı:", bad_dist.count())
    print("2c payment xam dəyərləri:", [(r["payment"], r["count"]) for r in bad_payment_raw])

    # Qayda 1: fare > 0 və distance_km > 0 saxlanılır.
    # Qayda 2: payment = upper(trim(payment)) — daxili funksiyalar, UDF yox.
    clean = (
        trips.filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
        .withColumn("payment_norm", F.upper(F.trim(F.col("payment"))))
        .withColumn("day", F.to_date(F.col("pickup_ts")))
    )
    clean_rows, _ = time_it("2d təmizlənmiş DataFrame count", lambda: clean.count())
    pay_norm = clean.groupBy("payment_norm").count().orderBy(F.desc("count")).collect()
    print("2e payment normallaşdırılmış dəyərlər:",
          [(r["payment_norm"], r["count"]) for r in pay_norm])
    print(f"2f silinən sətir sayı: {total_rows - clean_rows} "
          f"({100.0 * (total_rows - clean_rows) / total_rows:.4f} %)")
    clean.cache().count()  # sonrakı addımlarda təkrar oxumanın qarşısını alır

    # ------------------------------------------------------------------ 3. Join və aqreqasiya
    section("3. BROADCAST JOIN VƏ AQREQASİYA — rayon × gün")
    spark.sparkContext.setJobDescription("3a - broadcast join")
    joined = clean.join(F.broadcast(zones), clean.pickup_zone == zones.zone_id, "inner")

    district_day = joined.groupBy("district", "day").agg(
        F.count("*").alias("trip_count"),
        F.round(F.sum("fare"), 2).alias("revenue"),
        F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
    )
    print("3a broadcast join FİZİKİ PLAN (explain formatted):")
    district_day.explain("formatted")
    res_bc, t_bc = time_it("3b broadcast join + rayon×gün aqreqasiyası",
                           lambda: district_day.orderBy("district", "day").collect())
    print("3c nəticə sətir sayı (rayon × gün):", len(res_bc))
    print("3d ilk 5 sətir:", [r.asDict() for r in res_bc[:5]])

    # Eyni sorğu Spark SQL ilə
    sql_view = "trips_clean"
    sql_view_zones = "zones_dim"
    clean.createOrReplaceTempView(sql_view)
    zones.createOrReplaceTempView(sql_view_zones)
    sql = f"""
        SELECT z.district, t.day,
               COUNT(*) AS trip_count,
               ROUND(SUM(t.fare), 2) AS revenue,
               ROUND(AVG(t.distance_km), 3) AS avg_distance_km
        FROM {sql_view} t
        JOIN {sql_view_zones} z ON t.pickup_zone = z.zone_id
        GROUP BY z.district, t.day
        ORDER BY z.district, t.day
    """
    res_sql, t_sql = time_it("3e Spark SQL eyni sorğu", lambda: spark.sql(sql).collect())
    print("3f DataFrame vs SQL nəticə sayı:", len(res_bc), len(res_sql))

    # Broadcast-sız variant (AQE-ni də söndürürük ki, avtomatik broadcast olmasın)
    old_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
    no_bc = clean.join(zones, clean.pickup_zone == zones.zone_id, "inner").groupBy(
        "district", "day"
    ).agg(
        F.count("*").alias("trip_count"),
        F.round(F.sum("fare"), 2).alias("revenue"),
        F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
    )
    print("3g broadcast-SIZ FİZİKİ PLAN (explain formatted):")
    no_bc.explain("formatted")
    _, t_nobc = time_it("3h broadcast-sız join + aqreqasiya", lambda: no_bc.collect())
    print(f"3i MÜQAYİSƏ: broadcast {t_bc:.2f} s | broadcast-sız {t_nobc:.2f} s "
          f"| sürətlənmə {t_nobc / max(t_bc, 0.001):.2f}x")

    # ------------------------------------------------------------------ 4. Skew
    section("4. SKEW — zona üzrə groupBy, hot-zona payı və salting")
    spark.sparkContext.setJobDescription("4a - skew: adi groupBy")
    spark.conf.set("spark.sql.shuffle.partitions", "8")  # task müddətləri aydın görünsün
    zone_naive = clean.groupBy("pickup_zone").count()
    zone_rows, t_naive = time_it("4a adi groupBy(pickup_zone).count()",
                                 lambda: zone_naive.orderBy(F.desc("count")).collect())
    top = zone_rows[0]
    hot_pct = 100.0 * top["count"] / clean_rows
    print(f"4b HOT ZONA: pickup_zone={top['pickup_zone']}, "
          f"gediş={top['count']}, pay={hot_pct:.2f} %")
    print("4c ilk 5 zona:", [(r["pickup_zone"], r["count"]) for r in zone_rows[:5]])
    print("4d Spark UI: Stages səhifəsində '4a - skew: adi groupBy' job-unun "
          "task müddətlərinin paylanmasını screenshot edin (1 uzun task = straggler).")

    # Salting: 2 mərhələli aqreqasiya
    spark.sparkContext.setJobDescription("4b - skew: salting 2 mərhalali")
    salted = clean.withColumn("salt", F.col("trip_id") % F.lit(SALT_BUCKETS))
    stage1 = salted.groupBy("pickup_zone", "salt").agg(F.count("*").alias("part_count"))
    zone_salted = stage1.groupBy("pickup_zone").agg(
        F.sum("part_count").alias("count")
    )
    zone_salted_rows, t_salted = time_it(
        f"4e salting ({SALT_BUCKETS} duz) 2 mərhələli groupBy",
        lambda: zone_salted.orderBy(F.desc("count")).collect(),
    )
    naive_map = {r["pickup_zone"]: r["count"] for r in zone_rows}
    salted_map = {r["pickup_zone"]: r["count"] for r in zone_salted_rows}
    same = naive_map == salted_map
    print(f"4f nəticələr eynidirmi? {same} | zona sayı: {len(naive_map)} / {len(salted_map)}")
    assert same, "Salting nəticəsi adi groupBy ilə üst-üstə düşmür!"
    print(f"4g MÜQAYİSƏ: adi {t_naive:.2f} s | salting {t_salted:.2f} s "
          f"| sürətlənmə {t_naive / max(t_salted, 0.001):.2f}x")

    spark.conf.set("spark.sql.adaptive.enabled", old_aqe)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "104857600")  # 100 MB

    # ------------------------------------------------------------------ 5. Performans parametrləri
    section("5. PERFORMANS — shuffle.partitions (200 vs 8) və cache()")
    bench = clean.join(F.broadcast(zones), clean.pickup_zone == zones.zone_id, "inner")
    agg_a = lambda: bench.groupBy("district").agg(
        F.count("*").alias("n"), F.round(F.sum("fare"), 2).alias("rev")
    ).collect()
    agg_b = lambda: bench.groupBy("payment_norm").agg(
        F.count("*").alias("n"), F.round(F.sum("fare"), 2).alias("rev")
    ).collect()

    for sp in (200, 8):
        spark.conf.set("spark.sql.shuffle.partitions", str(sp))
        spark.sparkContext.setJobDescription(f"5 - shuffle.partitions={sp}")
        _, t = time_it(f"5a spark.sql.shuffle.partitions={sp} (rayon üzrə aqreqasiya)", agg_a)
        print(f"   -> partition sayı {sp}, müddət {t:.2f} s")

    spark.conf.set("spark.sql.shuffle.partitions", "8")
    spark.sparkContext.setJobDescription("5b - cache olmadan 2 aqreqasiya")
    _, t_nocache = time_it("5b cache() OLMADAN iki aqreqasiya", lambda: (agg_a(), agg_b()))
    bench_cached = bench.cache()
    bench_cached.count()  # materializasiya
    spark.sparkContext.setJobDescription("5c - cache ilə 2 aqreqasiya")
    _, t_cache = time_it("5c cache() İLƏ iki aqreqasiya (materializasiya daxil)",
                         lambda: (agg_a(), agg_b()))
    print(f"5d MÜQAYİSƏ: cache-siz {t_nocache:.2f} s | cache-li {t_cache:.2f} s")
    bench_cached.unpersist()

    # ------------------------------------------------------------------ 6. Data lake
    section("6. DATA LAKE — gün üzrə partitionlanmış Parquet və partition pruning")
    spark.sparkContext.setJobDescription("6 - data lake yazma")
    _, t_write = time_it("6a Parquet yazma (partitionBy='day')",
                         lambda: district_day.write.mode("overwrite").partitionBy("day").parquet(LAKE))

    day_dirs = sorted(
        d for d in os.listdir(LAKE)
        if os.path.isdir(os.path.join(LAKE, d)) and d.startswith("day=")
    ) if os.path.isdir(LAKE) else []
    file_count = sum(
        1 for root, _, files in os.walk(LAKE)
        for fn in files if fn.endswith(".parquet")
    )
    print(f"6b {LAKE} qovluğunda {len(day_dirs)} gün qovluğu, {file_count} Parquet faylı")
    print("6c gün qovluqları:", day_dirs)

    target_day = day_dirs[0].split("=", 1)[1] if day_dirs else "2026-01-01"
    lake_df = spark.read.parquet(LAKE)
    pruned = lake_df.filter(F.col("day") == F.lit(target_day))
    print(f"6d '{target_day}' günü filtrləyən sorğunun FİZİKİ PLANI "
          "(PartitionFilters xəttinə baxın):")
    pruned.explain("formatted")
    print("6e filtr nəticəsi (sətir sayı):", pruned.count())

    # Ədalətli müqayisə: DuckDB
    try:
        import duckdb
        glob_path = os.path.abspath(f"{TRIPS}/month=*.parquet").replace("\\", "/")
        q = f"""
            SELECT COUNT(*) AS n, ROUND(SUM(fare), 2) AS revenue
            FROM read_parquet('{glob_path}')
            WHERE fare > 0
        """
        _, t_duck = time_it("6f DuckDB (eyni Parquet faylları, fare > 0)",
                            lambda: duckdb.sql(q).fetchall())
        print("6g DuckDB nəticə:", duckdb.sql(q).fetchall())
        print(f"6h MÜQAYİSƏ: PySpark (bütün addımlar) vs DuckDB yalnız oxuma+aqreqasiya "
              f"= {t_duck:.2f} s")
    except ImportError:
        print("6f DuckDB quraşdırılmayıb: pip install duckdb (müqayisə üçün tələb olunur)")

    spark.stop()
    section("TAMAMLANDI — bütün [TIME] xətlərini REPORT.md-ə köçürün")


if __name__ == "__main__":
    main()
