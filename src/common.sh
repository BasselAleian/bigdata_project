#!/usr/bin/env bash
# Variables partagées par tous les scripts. À sourcer : `source src/common.sh`
set -euo pipefail

# Sur Onyxia, le bucket personnel s'appelle comme le namespace : user-<identifiant>
export BUCKET="${BUCKET:-${KUBERNETES_NAMESPACE:-}}"
: "${BUCKET:?Définir BUCKET (sur Onyxia : export BUCKET=\$KUBERNETES_NAMESPACE)}"

export PREFIX="${PREFIX:-bigdata_project}"
export S3_BASE="s3://${BUCKET}/${PREFIX}"        # chemin vu par la CLI aws
export S3A_BASE="${S3A_BASE:-s3a://${BUCKET}/${PREFIX}}"      # chemin vu par Spark
export LOCAL_DATA="${LOCAL_DATA:-data}"          # copie locale (non versionnée)

# CLI S3 : profil "default" configuré par Onyxia (cf. cours, lab S3)
s3() { aws s3 --profile "${AWS_PROFILE_NAME:-default}" "$@"; }

banner() {
  local ns="?"
  [ -f /var/run/secrets/kubernetes.io/serviceaccount/namespace ] && ns=$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace)
  echo "=================================================================="
  echo " $1"
  echo " Onyxia namespace : ${KUBERNETES_NAMESPACE:-$ns} | bucket : ${BUCKET}"
  echo " Date (Europe/Paris) : $(TZ=Europe/Paris date '+%Y-%m-%d %H:%M:%S %Z')"
  echo "=================================================================="
}
