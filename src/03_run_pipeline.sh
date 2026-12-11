#!/usr/bin/env bash
# Étape 3 : exécute le pipeline Spark raw -> bronze -> silver -> gold sur S3.
# Sur Onyxia (service vscode-pyspark), Spark tourne en local[*] dans le pod du service (comme dans le cours).
source "$(dirname "$0")/common.sh"
mkdir -p logs k8s
LOG="logs/03_pipeline_$(date +%Y%m%d_%H%M%S).log"
banner "03 - Pipeline Spark (bronze / silver / gold)" | tee "$LOG"

# Trace Kubernetes : pods du namespace et spec du pod qui exécute Spark
if command -v kubectl >/dev/null 2>&1; then
  { echo "--- $(TZ=Europe/Paris date '+%Y-%m-%d %H:%M:%S')"; kubectl get pods -o wide; } > logs/03_k8s_pods.log 2>&1 || true
  kubectl get pod "$(hostname)" -o yaml > k8s/onyxia-vscode-pyspark-pod.yaml 2>/dev/null || true
fi

spark-submit --master "${SPARK_MASTER:-local[*]}" src/pipeline.py --base "${S3A_BASE}" --keep-ui-seconds "${KEEP_UI:-0}" 2>&1 \
  | grep -v -e "^\[Stage" -e "WARN" | tee -a "$LOG"

echo; echo "Contenu traité sur S3 :" | tee -a "$LOG"
for z in bronze silver gold run_logs; do s3 ls --recursive --human-readable "${S3_BASE}/${z}/" | tee -a "$LOG"; done
s3 ls --recursive --summarize --human-readable "${S3_BASE}/" | tail -2 | tee -a "$LOG"
cat logs/03_k8s_pods.log 2>/dev/null | tee -a "$LOG" || true
echo "Log : $LOG"
