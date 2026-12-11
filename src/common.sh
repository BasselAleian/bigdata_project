#!/usr/bin/env bash
# Variables partagées par tous les scripts. À sourcer : `source src/common.sh`
set -euo pipefail

# Bucket personnel Onyxia (= votre identifiant Onyxia). À définir avant de lancer :
#   export BUCKET=<votre_identifiant_onyxia>
: "${BUCKET:?Définir BUCKET, ex: export BUCKET=mon_id_onyxia}"

export PREFIX="${PREFIX:-bigdata_project}"
export S3_BASE="s3/${BUCKET}/${PREFIX}"          # alias mc (pré-configuré sur Onyxia)
export S3A_BASE="${S3A_BASE:-s3a://${BUCKET}/${PREFIX}}"      # chemin vu par Spark
export LOCAL_DATA="${LOCAL_DATA:-data}"          # copie locale (non versionnée)

banner() {
  local ns="?"
  [ -f /var/run/secrets/kubernetes.io/serviceaccount/namespace ] && ns=$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace)
  echo "=================================================================="
  echo " $1"
  echo " Onyxia namespace : ${KUBERNETES_NAMESPACE:-$ns} | bucket : ${BUCKET}"
  echo " Date (Europe/Paris) : $(TZ=Europe/Paris date '+%Y-%m-%d %H:%M:%S %Z')"
  echo "=================================================================="
}
