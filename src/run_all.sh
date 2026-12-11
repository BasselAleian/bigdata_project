#!/usr/bin/env bash
# Lance toute la chaîne. Rejouable : chaque étape écrase sa sortie (mode overwrite / aws s3 cp).
set -euo pipefail
cd "$(dirname "$0")/.."
bash src/01_download.sh
bash src/02_upload_raw.sh
bash src/03_run_pipeline.sh
bash src/04_verify.sh
bash src/05_benchmark.sh
bash src/06_show_results.sh
