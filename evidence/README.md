# Preuves d'exécution

Run final du 11/12/2026 sur Onyxia, à partir d'un clone propre du dépôt. Chaque capture montre le
namespace Onyxia (`user-b-aleian-ece`) et la date-heure (bandeau affiché par chaque script).

| N° | Fichier | Composant | Contenu |
|---|---|---|---|
| 01 | 01_download_sha256.png | curl | `01_download.sh` : téléchargement + SHA-256 OK |
| 02 | 02_s3_raw.png | S3 (CLI aws) | `02_upload_raw.sh` : zone raw du bucket (3 objets, 3,3 Mio) |
| 03 | 03_spark_pipeline_gold1.png | Spark | `03_run_pipeline.sh` : timings bronze/silver/gold + table gold 1 |
| 04 | 04_spark_pipeline_gold2_qualite.png | Spark | table gold 2 + rapport qualité + métriques du run |
| 05 | 05_k8s_pod.png | Kubernetes | `kubectl get pods` : pod vscode-pyspark (4 CPU, 3800 Mi) qui exécute Spark |
| 06 | 06_verification.png | pandas | `04_verify.sh` : 108 cellules comparées, VERIFICATION OK |
| 07 | 07_benchmark.png | pandas, DuckDB, Spark | `05_benchmark.sh` : mesures des alternatives, simulation ×100 |
| 08 | 08_s3_bucket_raw_et_traite.png | S3 (CLI aws) | `06_show_results.sh` : bucket complet (raw, bronze, silver, gold, run_logs) |
