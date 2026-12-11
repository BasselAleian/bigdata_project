#!/usr/bin/env bash
# Étape 2 : dépose les CSV bruts tels quels sur le stockage objet S3 d'Onyxia (zone raw).
source "$(dirname "$0")/common.sh"
banner "02 - Dépôt des données brutes sur S3"

mc cp "${LOCAL_DATA}/raw/dc-wikia-data.csv"     "${S3_BASE}/raw/comics/publisher=dc/dc-wikia-data.csv"
mc cp "${LOCAL_DATA}/raw/marvel-wikia-data.csv" "${S3_BASE}/raw/comics/publisher=marvel/marvel-wikia-data.csv"
mc cp "${LOCAL_DATA}/raw/SHA256SUMS"            "${S3_BASE}/raw/comics/SHA256SUMS"

echo; echo "Contenu de ${S3_BASE}/raw :"
mc ls --recursive "${S3_BASE}/raw"
mc du "${S3_BASE}/raw"
