# Kubernetes

Aucun manifeste n'est appliqué à la main : le service Onyxia `vscode-pyspark` est déployé depuis le
catalogue (chart Helm géré par Onyxia) dans notre namespace `user-<identifiant>`. Spark y tourne en
`local[*]` : le driver et les executors partagent la JVM de ce pod, comme dans les labs du cours.

`src/03_run_pipeline.sh` exporte la spécification réelle de ce pod dans
`k8s/onyxia-vscode-pyspark-pod.yaml` (`kubectl get pod $(hostname) -o yaml`) et la liste des pods
du namespace au moment du run dans `logs/03_k8s_pods.log`.
