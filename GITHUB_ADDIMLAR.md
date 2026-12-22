# GitHub-a təhvil vermə — addım-addım (Reqsane Tagiyeva, M2026201136)

**GitHub profili:** https://github.com/tagiyevareqsane29-ctrl/
**Repo adı (mütləq):** `R-qsan-`
**Təhvil linki:** https://github.com/tagiyevareqsane29-ctrl/R-qsan-
**Təhvil:** GitHub linki, növbəti dərsdən **bir gün əvvəl**.
Gecikmə hər gün üçün −10 %, **3 gündən sonra qəbul edilmir**.
Data faylları (`trips_*/`, `zones_*.csv`, `lake/`) **yüklənmir** — `.gitignore` bunu təmin edir.

---

## 0) Kompüterinizdə icra (GitHub-a yükləmədən əvvəl)

```powershell
cd "C:\Users\user\Documents\Default Project"
python -m pip install numpy pandas pyarrow pyspark duckdb
python gen_w5.py 2026201136
python w5_solution.py > results.txt
```

- Skript işləyərkən ikinci terminalda `whoami` və `date` işlədin, screenshot alın.
- `http://localhost:4040` → Spark UI; sessiya adı `w5_2026201136` görünməlidir.
- `results.txt`-dəki `[TIME]`, hot zona və plan xətlərini `REPORT.md`-ə köçürün.
- `screenshots/` qovluğuna 5 görüntünü qoyun (`screenshots/README.md` siyahısı).
- `DECISIONS.md` və `AI_USAGE.md`-i öz ölçmələrinizlə yoxlayıb təsdiqləyin.

## 1) Git quraşdırın (bu kompüterdə Git yoxdur)

https://git-scm.com/downloads → **Windows** installer, default seçimlərlə quraşdırın.
Sonra **yeni** PowerShell açın:

```powershell
git --version
git config --global user.name "Reqsane Tagiyeva"
git config --global user.email "<GitHub-emailiniz>"
```

## 2) GitHub-da boş repo yaradın

1. https://github.com/new → **Repository name:** `R-qsan-`
2. **Public** (və ya Private, müəllimə access verin), **Add a README file işarələməyin** (bizim `README.md` var).
3. **Create repository** → `https://github.com/tagiyevareqsane29-ctrl/R-qsan-.git` ünvanını kopyalayın (və ya aşağıdakı hazır komandalardan istifadə edin).

## 3) Ən azı 5 MƏNALI commit (Git CLI ilə — tövsiyə olunur)

Eyni qovluqda ardıcıl işlədin (hər commit real mərhələyə uyğundur):

```powershell
cd "C:\Users\user\Documents\Default Project"

# Commit 1 — fərdi data generator və data fayllarının istisnası
git init
git add gen_w5.py .gitignore
git commit -m "Add individual data generator for ID 2026201136 and .gitignore"

# Commit 2 — PySpark həll skripti (1-6 addımlar)
git add w5_solution.py
git commit -m "Implement PySpark cleaning, broadcast join, salting, tuning and data lake"

# Commit 3 — real icra nəticələri və sübut görüntüləri
git add results.txt screenshots/
git commit -m "Add measured run results and Spark UI / terminal screenshots"

# Commit 4 — ölçmələrlə doldurulmuş hesabat
git add REPORT.md
git commit -m "Write performance report with measured timings and skew analysis"

# Commit 5 — qərar jurnalı, AI qeydi və işlətmə təlimatı
git add DECISIONS.md AI_USAGE.md README.md GITHUB_ADDIMLAR.md
git commit -m "Add decision log, AI usage note and setup instructions"

# Yükləmə (sizin profiliniz)
git remote add origin "https://github.com/tagiyevareqsane29-ctrl/R-qsan-.git"
git branch -M main
git push -u origin main
```

Yoxlama: `git log --oneline` → 5+ commit; `git status` → `nothing to commit`;
`git ls-files` siyahısında **heç bir** `trips_...parquet` və ya `zones_...csv` olmamalıdır.

## Alternativ: Git quraşdırmadan, birbaşa veb ilə (5 commit)

GitHub repo → **Add file → Upload files**. Faylları 5 dəfəyə bölərək yükləyin,
hər dəfə ayrı commit mesajı yazın:

| Commit | Fayllar | Commit mesajı |
|---|---|---|
| 1 | `gen_w5.py`, `.gitignore` | `Add individual data generator for ID 2026201136` |
| 2 | `w5_solution.py` | `Implement PySpark pipeline (cleaning, join, skew, tuning, lake)` |
| 3 | `results.txt`, `screenshots/*` | `Add measured results and Spark UI screenshots` |
| 4 | `REPORT.md` | `Add report with measured timings` |
| 5 | `DECISIONS.md`, `AI_USAGE.md`, `README.md` | `Add decision log, AI usage and README` |

> Vebə yükləyərkən `trips_2026201136/` və `zones_2026201136.csv`-ı **seçməyin**!

## 4) Təhvil və müdafiə

- Müəllimə göndərin: `https://github.com/tagiyevareqsane29-ctrl/R-qsan-`
- Eyni ID ilə (`python gen_w5.py 2026201136`) data yenidən yaradılıb rəqəmləriniz
  yoxlanılır → **başqa ID ilə işlədilmiş nəticə 0 bal**.
- **Şifahi müdafiə (5 dəq) mütləqdir**, müdafiəsiz iş qiymətləndirilmir.
  `REPORT.md`-in son bölməsindəki 5 suala hazır olun.
