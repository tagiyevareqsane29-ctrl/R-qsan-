# Screenshot siyahısı (mütləq əlavə edin)

Bu qovluğa aşağıdakı görüntüləri `.png` kimi qoyun:

1. `terminal_whoami_date.png` — terminalda `whoami` və `date` çıxışı
   (`w5_solution.py` işləyərkən və ya əvvəlində).
2. `spark_ui_appname.png` — http://localhost:4040 → **Spark UI / Jobs**,
   yuxarıda tələb olunan **`w5_2026201136`** sessiya adı görünməlidir.
3. `explain_broadcast_join.png` — addım 3-ün `explain("formatted")`
   çıxışı (`BroadcastHashJoin` görünməlidir).
4. `spark_ui_skew_tasks.png` — addım 4a (`4a - skew: adi groupBy`) üçün
   Stages → task müddətlərinin paylanması (bir uzun "straggler" task).
5. `explain_partition_pruning.png` — addım 6-da bir gün filtrinin
   `explain("formatted")` çıxışında `PartitionFilters` xətti.

İstəyə bağlı: `explain_no_broadcast.png` (`SortMergeJoin`),
`spark_ui_salting.png` (salting sonrası task müddətləri).
