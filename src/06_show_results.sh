#!/usr/bin/env bash
# Étape 6 : affiche l'état du bucket et les résultats gold (pour les captures d'écran).
source "$(dirname "$0")/common.sh"
banner "06 - Contenu du bucket S3 et résultats gold"
echo "## Contenu du bucket"; s3 ls --recursive --human-readable --summarize "${S3_BASE}/"
for t in female_share_by_decade alignment_visibility_by_sex; do
  echo; echo "## gold/${t}"
  f=$(s3 ls "${S3_BASE}/gold/${t}_csv/" | awk '{print $NF}' | grep '^part-' | head -1)
  s3 cp --quiet "${S3_BASE}/gold/${t}_csv/${f}" - | (command -v column >/dev/null && column -s, -t || cat)
done
