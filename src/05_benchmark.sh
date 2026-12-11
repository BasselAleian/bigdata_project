#!/usr/bin/env bash
# Étape 5 : mesure des alternatives (pandas, DuckDB, Spark local, CSV vs Parquet, simulation x100).
source "$(dirname "$0")/common.sh"
mkdir -p logs
LOG="logs/05_benchmark_$(date +%Y%m%d_%H%M%S).log"
banner "05 - Benchmark des alternatives" | tee "$LOG"
python3 -c "import duckdb" 2>/dev/null || pip install -q duckdb
[ -d "${LOCAL_DATA}/verify/raw" ] || s3 cp --recursive --quiet "${S3_BASE}/raw/" "${LOCAL_DATA}/verify/raw/"
s3 cp --recursive --quiet "${S3_BASE}/run_logs/latest/" "${LOCAL_DATA}/verify/latest/"
cat "${LOCAL_DATA}"/verify/latest/part-* > "${LOCAL_DATA}/verify/latest.json"
spark-submit --master "local[*]" src/benchmark.py --raw "${LOCAL_DATA}/verify/raw" --spark-metrics "${LOCAL_DATA}/verify/latest.json" \
  --with-spark --master "local[*]" --repeat 5 --scale 100 2>&1 | grep -v -e "^\[Stage" -e "WARN" | tee -a "$LOG"
