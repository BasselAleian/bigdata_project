# Kubernetes

Aucun manifeste n'est appliqué à la main : le service Onyxia (Jupyter-pyspark) est déployé depuis
le catalogue (chart Helm géré par Onyxia), et Spark crée lui-même ses pods executors dans notre namespace
(mode Spark-on-Kubernetes, `spark.master k8s://...`).

`src/03_run_pipeline.sh` exporte automatiquement la spécification réelle d'un pod executor créé
pendant le run dans `k8s/spark-executor-pod.yaml`, et la liste des pods Spark observés pendant
l'exécution dans `logs/03_k8s_pods_during_run.log`.
