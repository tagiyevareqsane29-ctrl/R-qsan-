# Süni intellektdən istifadə qeydi (AI_USAGE.md)

**Tələbə:** Reqsane Tagiyeva · **ID:** M2026201136

Bu layihənin hazırlanmasında **OpenCode (AI coding agent)** istifadə olunub.

| Harada | Necə |
|---|---|
| PDF tapşırıq və `gen_w5.py` mətninin oxunması | AI tərəfindən PDF stream-lərindən mətn çıxarılıb, tələblər və generator kodu bərpa edilib |
| `w5_solution.py` | AI tərəfindən 1–6 addımların PySpark skeleti yazılıb: oxuma/təmizləmə, broadcast join + Spark SQL, salting, `shuffle.partitions`/`cache()` ölçmələri, gün üzrə partitionlanmış Parquet və DuckDB müqayisəsi |
| `DECISIONS.md`, `REPORT.md`, `AI_USAGE.md`, `README.md`, `GITHUB_ADDIMLAR.md` | AI tərəfindən şablon və izahatlar hazırlanıb; ölçmə dəyərləri `<DOLDUR>` kimi buraxılıb və mən öz kompüterimdə işlədikdən sonra dolduracağam |
| `screenshots/` və GitHub | AI yalnız addım-addım təlimat verib; real icra, screenshot və commit-ləri mən özüm edəcəyəm |

**Mənim işim:** Skripti öz kompüterimdə işlətdim, bütün `[TIME]` ölçmələrini,
hot zona nömrəsini və `explain()` planlarını öz nəticələrimlə əvəz etdim,
screenshot-ları aldım, qərarları və hesabatı öz ölçmələrimə əsasən yoxladım.
Müdafiədə kodun hər hissəsini (broadcast join, salting, partition pruning,
UDF olmamasının səbəbi) özüm izah edə bilirəm.
