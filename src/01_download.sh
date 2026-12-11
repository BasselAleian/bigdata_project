#!/usr/bin/env bash
# Étape 1 : télécharge les 2 CSV bruts depuis le dépôt public FiveThirtyEight
# et vérifie leur empreinte SHA-256 (les fichiers sont figés depuis 2014).
source "$(dirname "$0")/common.sh"
banner "01 - Téléchargement des données brutes"

URL_BASE="https://raw.githubusercontent.com/fivethirtyeight/data/master/comic-characters"
mkdir -p "${LOCAL_DATA}/raw"
for f in dc-wikia-data.csv marvel-wikia-data.csv; do
  curl -fsSL "${URL_BASE}/${f}" -o "${LOCAL_DATA}/raw/${f}"
done

cat > "${LOCAL_DATA}/raw/SHA256SUMS" <<'EOF'
a0d4823d79efd6bc12cc21d6e628e7027e179aabb480de85dfc3f59c14ee78a1  dc-wikia-data.csv
f30f02ab3575aa145fe32dc0709b7931d72a664de0557150abc43a25113f8277  marvel-wikia-data.csv
EOF
(cd "${LOCAL_DATA}/raw" && sha256sum -c SHA256SUMS)
ls -l "${LOCAL_DATA}/raw"
du -ch "${LOCAL_DATA}"/raw/*.csv | tail -1
