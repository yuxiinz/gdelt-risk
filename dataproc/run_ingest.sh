#!/usr/bin/env bash
# Download a long range of GDELT into the canonical layer, one month per Spark job.
# The canonical layer does not depend on locations or rules, so this is done once.
# Months whose last day is already in HDFS are skipped, so the script can be stopped and re-run.
#
#   nohup env SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_ingest.sh 2022-01-01 2026-12-03 > ~/ingest.log 2>&1 &
#   tail -f ~/ingest.log
#
# About 400 s per month with 8 x 4 cores (measured on 2022): five years is about 6.5 hours,
# about 55 GB (x3 replicas in HDFS) and 15,000 files.
set -euo pipefail
cd "$(dirname "$0")/.."
START=$1; END=$2
HDFS_BASE=${HDFS_BASE:-/user/$USER/gdelt-risk}
PY=${PY:-python3}
OUT=dataproc/ingest_report.txt
mapfile -t MONTHS < <($PY - "$START" "$END" <<'PY'
import sys
from datetime import date, timedelta
start, end = date.fromisoformat(sys.argv[1]), date.fromisoformat(sys.argv[2])
day = start
while day <= end:
    nxt = (day.replace(day=1) + timedelta(days=32)).replace(day=1)
    print(day, min(nxt - timedelta(days=1), end))
    day = nxt
PY
)
echo "== $(date -u)  ingest $START .. $END in ${#MONTHS[@]} monthly jobs  (executors ${SPARK_EXECUTORS:-4} x ${SPARK_EXECUTOR_CORES:-2})" | tee -a "$OUT"
for month in "${MONTHS[@]}"; do
  read -r FROM TO <<< "$month"
  if hdfs dfs -test -d "$HDFS_BASE/counts/gdelt_mentions/stream=english/dt=$TO" 2>/dev/null; then
    echo "$FROM .. $TO: already in HDFS, skipped" | tee -a "$OUT"; continue
  fi
  t=$(date +%s)
  result=$(dataproc/submit.sh batch/ingest_spark.py --start "$FROM" --end "$TO" --out "hdfs://$HDFS_BASE" 2>&1 \
           | grep -E "files,|Error|Exception" | grep -v GoogleCloudStorageImpl | sort -u | tr '\n' ' ' || true)
  echo "$FROM .. $TO: ${result:-no output (check the job)} ($(( $(date +%s) - t )) s)" | tee -a "$OUT"
done
hdfs dfs -du -s -h "$HDFS_BASE/canonical/gdelt_events" "$HDFS_BASE/canonical/gdelt_mentions" | tee -a "$OUT"
hdfs dfs -count -q -h "/user/$USER" | tee -a "$OUT"
echo "== done $(date -u)" | tee -a "$OUT"
