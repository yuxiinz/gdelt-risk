#!/usr/bin/env bash
# Build dist/gdelt-risk-code.zip: only what the cluster needs (no data, no venvs, no reports).
# Upload it with "Upload File" in https://dataproc.hpc.nyu.edu/ssh, then on the cluster:
#   unzip -o gdelt-risk-code.zip -d ~/gdelt-risk && cd ~/gdelt-risk
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p dist
rm -f dist/gdelt-risk-code.zip
zip -qr dist/gdelt-risk-code.zip \
  common batch dataproc tools benchmark requirements.txt \
  live/__init__.py live/config_live.yaml \
  stream/__init__.py stream/snapshot.py \
  slice_red_sea/*.py slice_red_sea/config.yaml slice_red_sea/data/disruptions.csv \
  -x "*/__pycache__/*" "dataproc/venv/*" "dataproc/env.tar.gz" "dataproc/*_report.txt" \
     "dataproc/*_out/*" "dataproc/config_*.yaml" "dataproc/benchmark/*" "dataproc/backtest/*"
unzip -l dist/gdelt-risk-code.zip | tail -1
ls -lh dist/gdelt-risk-code.zip
