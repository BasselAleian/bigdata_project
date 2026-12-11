#!/usr/bin/env bash
# Étape 4 : vérification indépendante. On récupère le brut et le gold avec la CLI `aws`
# (et non Spark), puis pandas recalcule le résultat depuis le brut et le compare au gold.
source "$(dirname "$0")/common.sh"
mkdir -p logs
LOG="logs/04_verify_$(date +%Y%m%d_%H%M%S).log"
banner "04 - Vérification indépendante (pandas vs gold Spark)" | tee "$LOG"
rm -rf "${LOCAL_DATA}/verify" && mkdir -p "${LOCAL_DATA}/verify"
s3 cp --recursive --quiet "${S3_BASE}/raw/"  "${LOCAL_DATA}/verify/raw/"
s3 cp --recursive --quiet "${S3_BASE}/gold/" "${LOCAL_DATA}/verify/gold/"
python3 src/verify.py --raw "${LOCAL_DATA}/verify/raw" --gold "${LOCAL_DATA}/verify/gold/female_share_by_decade" 2>&1 | tee -a "$LOG"
