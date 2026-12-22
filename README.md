# R-qsan- — Həftə 5 fərdi tapşırıq

**Tələbə:** Reqsane Tagiyeva · **ID:** M2026201136 · **Qrup:** M656a
**Mövzu:** PySpark, skew və data lake · **Müəllim:** Mehran Hematyar
**GitHub:** https://github.com/tagiyevareqsane29-ctrl/R-qsan-

≥5 mənalı commit, Spark UI sübutdur (`SparkSession` adı `w5_2026201136`),
bütün ölçmələr öz kompüterinizdə aparılır.

## Struktur

| Fayl | Təyinatı |
|---|---|
| `gen_w5.py` | Müəllimin fərdi data generatoru (`python gen_w5.py 2026201136`) |
| `w5_solution.py` | Tapşırığın 1–6 addımlarını icra edən PySpark skripti |
| `REPORT.md` | Hesabat (ölçmə nəticələri ilə doldurulur) |
| `DECISIONS.md` | Qərar jurnalı (≥3 qərar + rədd edilən alternativ) |
| `AI_USAGE.md` | Süni intellektdən istifadə qeydi |
| `screenshots/` | Spark UI, `whoami`/`date`, `explain()` görüntüləri |
| `results.txt` | Skriptin çıxışı (istəyə bağlı, kiçik mətn faylı) |

`trips_2026201136/`, `zones_2026201136.csv` və `lake/` **GitHub-a yüklənmir** (`.gitignore`).

## İşlətmə qaydası (öz kompüterinizdə)

```powershell
# 1) Mühit (Python 3.10+ və Java 11/17 lazımdır)
python -m pip install numpy pandas pyarrow pyspark duckdb

# 2) Fərdi datanı yaradın (təxminən 5–6 milyon sətir, 3 Parquet faylı)
python gen_w5.py 2026201136

# 3) Həll skriptini işlədin və çıxışı saxlayın
python w5_solution.py > results.txt

# 4) Skript işləyərkən ikinci terminalda açın və screenshot alın:
whoami
date
# Spark UI: http://localhost:4040  (appName = w5_2026201136)
```

> **Diqqət:** `results.txt`-dəki `[TIME]` xətləri, hot zona payı və plan çıxışları
> `REPORT.md`-ə köçürülməlidir. Screenshot-lar `screenshots/` qovluğuna qoyulur.

GitHub-a yükləmə addımları: `GITHUB_ADDIMLAR.md`.
