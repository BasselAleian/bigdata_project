#!/usr/bin/env bash
# Étape 3 : exécute le pipeline Spark raw -> bronze -> silver -> gold sur S3.
# Sur Onyxia (Jupyter-pyspark / VSCode-pyspark), Spark lance ses executors en pods Kubernetes.
source "$(dirname "$0")/common.sh"
mkdir -p logs k8s
LOG="logs/03_pipeline_$(date +%Y%m%d_%H%M%S).log"
banner "03 - Pipeline Spark (bronze / silver / gold)" | tee "$LOG"

# Trace Kubernetes : on relève les pods Spark pendant l'exécution
if command -v kubectl >/dev/null 2>&1; then
  ( while true; do
      echo "--- $(TZ=Europe/Paris date '+%H:%M:%S')"; kubectl get pods -l spark-role -o wide 2>/dev/null
      if [ ! -s k8s/spark-executor-pod.yaml ]; then
        P=$(kubectl get pods -l spark-role=executor -o name 2>/dev/null | head -1)
        [ -n "$P" ] && kubectl get "$P" -o yaml > k8s/spark-executor-pod.yaml 2>/dev/null
      fi
      sleep 3
    done ) > logs/03_k8s_pods_during_run.log 2>&1 &
  WATCH=$!
fi

python src/pipeline.py --base "${S3A_BASE}" --keep-ui-seconds "${KEEP_UI:-0}" 2>&1 \
  | grep -v -e "^\[Stage" -e "WARN" | tee -a "$LOG"

[ -n "${WATCH:-}" ] && kill "$WATCH" 2>/dev/null || true
echo; echo "Contenu traité sur S3 :" | tee -a "$LOG"
mc ls --recursive "${S3_BASE}/bronze" "${S3_BASE}/silver" "${S3_BASE}/gold" "${S3_BASE}/run_logs" | tee -a "$LOG"
mc du "${S3_BASE}" | tee -a "$LOG"
echo "Log : $LOG | pods : logs/03_k8s_pods_during_run.log"
