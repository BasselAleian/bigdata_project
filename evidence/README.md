# Preuves d'exécution

Chaque capture montre le namespace / l'identifiant Onyxia et la date-heure.

| N° | Fichier | Contenu |
|---|---|---|
| 01 | 01_onyxia_service.png | Service Jupyter-pyspark lancé (page « Mes services », identifiant visible) |
| 02 | 02_download_sha256.png | `01_download.sh` : téléchargement + SHA-256 OK |
| 03 | 03_s3_raw.png | `02_upload_raw.sh` : contenu de la zone raw du bucket |
| 04 | 04_spark_pipeline.png | `03_run_pipeline.sh` : timings, tables gold, rapport qualité |
| 05 | 05_k8s_pods.png | `kubectl get pods` : driver + executors Spark pendant le run |
| 06 | 06_spark_ui.png | Spark UI (jobs / stages) |
| 07 | 07_s3_processed.png | Bucket : bronze / silver / gold / run_logs |
| 08 | 08_verification.png | `04_verify.sh` : VERIFICATION OK |
| 09 | 09_benchmark.png | `05_benchmark.sh` : mesures des alternatives |
| 10 | 10_onyxia_file_explorer.png | Explorateur de fichiers S3 d'Onyxia (bucket, dossiers) |
