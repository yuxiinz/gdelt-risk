#!/usr/bin/env bash
# Download a long range of GDELT into the canonical layer, one month per Spark job.
# The canonical layer does not depend on locations or rules, so this is done once.
# Only days missing from HDFS are downloaded, so the script can be stopped and re-run at any time.
#
#   nohup env SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_ingest.sh 2022-01-01 2026-12-03 > ~/ingest.log 2>&1 &
#   tail -f ~/ingest.log
#
# About 400 s per month with 8 x 4 cores (measured on 2022): five years is about 6.5 hours,
# about 55 GB (x3 replicas in HDFS) and 15,000 files.
set -euo pipefail
cd "$(dirname "$0")/.."
START=$1; END=$2
TODAY_UTC=$(date -u +%Y-%m-%d)
if [[ ! "$END" < "$TODAY_UTC" ]]; then
  echo "refusing to ingest unfinished UTC date $END (must be < $TODAY_UTC UTC)" >&2
  exit 1
fi
HDFS_BASE=${HDFS_BASE:-/user/$USER/gdelt-risk}
if [[ -z "${PY:-}" && -f dataproc/env.tar.gz && -x dataproc/venv/bin/python ]]; then
  PY=dataproc/venv/bin/python
else
  PY=${PY:-python3}
fi
OUT=dataproc/ingest_report.txt
# Work list: every day never downloaded, as ranges of consecutive days within one month. A day
# counts as downloaded when the per-file counts table has it for events and mentions, both streams:
# that includes days whose files GDELT itself lacks (e.g. its 2025-06-14..07-02 outage), which have
# counts but no canonical data and must not be retried on every run. Days missing in the middle of
# a month are found too. Files that failed after retries show in the log ("N failed"); re-run that
# range with batch/ingest_spark.py directly.
mapfile -t MONTHS < <($PY - "$START" "$END" "$HDFS_BASE" <<'PY'
import re, subprocess, sys
from datetime import date, timedelta
start, end, base = date.fromisoformat(sys.argv[1]), date.fromisoformat(sys.argv[2]), sys.argv[3]
want = {start + timedelta(days=i) for i in range((end - start).days + 1)}
have = None
for table in ("gdelt_events", "gdelt_mentions"):
    for stream in ("english", "translated"):
        listing = subprocess.run(["hdfs", "dfs", "-ls", f"{base}/counts/{table}/stream={stream}"],
                                 capture_output=True, text=True).stdout
        days = {date.fromisoformat(d) for d in re.findall(r"dt=(\d{4}-\d{2}-\d{2})$", listing, re.M)}
        have = days if have is None else have & days
ranges = []
for day in sorted(want - have):
    if ranges and day == ranges[-1][1] + timedelta(days=1) and day.month == ranges[-1][1].month:
        ranges[-1][1] = day
    else:
        ranges.append([day, day])
for first, last in ranges:
    print(first, last)
print(f"{len(want - have)} of {len(want)} days not downloaded yet", file=sys.stderr)
PY
)
echo "== $(date -u)  ingest $START .. $END in ${#MONTHS[@]} jobs (missing days only)  (executors ${SPARK_EXECUTORS:-4} x ${SPARK_EXECUTOR_CORES:-2})" | tee -a "$OUT"
for month in "${MONTHS[@]}"; do
  read -r FROM TO <<< "$month"
  t=$(date +%s)
  MONTH_LOG=$(mktemp)
  if ! dataproc/submit.sh batch/ingest_spark.py --start "$FROM" --end "$TO" --out "hdfs://$HDFS_BASE" > "$MONTH_LOG" 2>&1; then
    grep -E "files,|Error|Exception|ingest failed" "$MONTH_LOG" | grep -v GoogleCloudStorageImpl | tail -20 | tee -a "$OUT"
    rm -f "$MONTH_LOG"
    exit 1
  fi
  result=$(grep -E "files,|Error|Exception" "$MONTH_LOG" | grep -v GoogleCloudStorageImpl | sort -u | tr '\n' ' ' || true)
  rm -f "$MONTH_LOG"
  echo "$FROM .. $TO: ${result:-no output (check the job)} ($(( $(date +%s) - t )) s)" | tee -a "$OUT"
done
hdfs dfs -du -s -h "$HDFS_BASE/canonical/gdelt_events" "$HDFS_BASE/canonical/gdelt_mentions" | tee -a "$OUT"
hdfs dfs -count -q -h "/user/$USER" | tee -a "$OUT"
echo "== done $(date -u)" | tee -a "$OUT"
