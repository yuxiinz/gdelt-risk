#!/usr/bin/env bash
# Step 3 on the cluster: ingest real GDELT for a range into HDFS (canonical layer), then score it.
#   dataproc/run_month.sh 2023-11-01 2023-12-31
# The first 28 days are baseline warm-up. Re-running a range overwrites just those days.
# If dataproc/expected/<START>_<END>/ exists (computed locally from the slice data), the
# cluster result is compared with it point by point.
# Writes dataproc/month_report.txt (send it back).
# SKIP_INGEST=1 reuses the canonical layer already in HDFS and only re-scores.
# Downloads are I/O bound: more executors make ingest faster, e.g.
#   SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_month.sh 2023-11-01 2023-12-31
set -euo pipefail
cd "$(dirname "$0")/.."
START=$1; END=$2
HDFS_BASE=${HDFS_BASE:-/user/$USER/gdelt-risk}
if [[ -z "${PY:-}" && -f dataproc/env.tar.gz && -x dataproc/venv/bin/python ]]; then
  PY=dataproc/venv/bin/python
else
  PY=${PY:-python3}
fi
CONFIG=dataproc/config_${START}_${END}.yaml
FEATURES="$HDFS_BASE/features_${START}_${END}"
EXPECTED=dataproc/expected/${START}_${END}
OUT=dataproc/month_report.txt
# The case-study labels cover PortWatch 2023-01-01..2024-06-30 (Bab el-Mandeb, Suez): outside it the
# summary's lead times would be wrong, so score_spark.py skips the summary.
LABEL_ARGS=()
if [[ ! "$START" < 2023-01-01 && ! "$END" > 2024-06-30 ]]; then LABEL_ARGS=(--disruptions slice_red_sea/data/disruptions.csv); fi
$PY - "$START" "$END" "$CONFIG" <<'PY'
import sys, yaml
sys.path.insert(0, '.'); from common.config import load_config
c = load_config("slice_red_sea/config.yaml")
c["period"]["start"], c["period"]["end"] = sys.argv[1], sys.argv[2]
yaml.safe_dump(c, open(sys.argv[3], "w"))
PY
{
  echo "== $(date -u)  user $USER  range $START .. $END"
  echo "   executors ${SPARK_EXECUTORS:-4} x ${SPARK_EXECUTOR_CORES:-2} cores x ${SPARK_EXECUTOR_MEMORY:-4g}"
  if [[ ${SKIP_INGEST:-0} == 1 ]]; then
    echo "== 1. ingest skipped (SKIP_INGEST=1): reusing $HDFS_BASE/canonical"
  else
    echo "== 1. ingest"
    t=$(date +%s)
    INGEST_LOG=$(mktemp)
    if ! dataproc/submit.sh batch/ingest_spark.py --start "$START" --end "$END" --out "hdfs://$HDFS_BASE" > "$INGEST_LOG" 2>&1; then
      tail -n 20 "$INGEST_LOG"
      rm -f "$INGEST_LOG"
      exit 1
    fi
    grep -E "files,|Error|Exception" "$INGEST_LOG" | grep -v GoogleCloudStorageImpl | sort -u || true
    rm -f "$INGEST_LOG"
    echo "ingest seconds: $(( $(date +%s) - t ))"
  fi
  hdfs dfs -du -s -h "$HDFS_BASE/canonical/gdelt_events" "$HDFS_BASE/canonical/gdelt_mentions"
  hdfs dfs -count -q -h "/user/$USER"

  echo "== 2. score"
  t=$(date +%s)
  dataproc/submit.sh batch/score_spark.py --config "$CONFIG" \
    --events "hdfs://$HDFS_BASE/canonical/gdelt_events" --mentions "hdfs://$HDFS_BASE/canonical/gdelt_mentions" \
    --counts "hdfs://$HDFS_BASE/counts/gdelt_events" ${LABEL_ARGS[@]+"${LABEL_ARGS[@]}"} \
    --out "hdfs://$FEATURES" 2>&1 | grep -vE "^\s*$|WARN|INFO" | tail -26
  echo "score seconds: $(( $(date +%s) - t ))"

  if [[ -d "$EXPECTED" ]]; then
    echo "== 3. compare with the expected result ($EXPECTED)"
    rm -rf dataproc/month_out
    hdfs dfs -get "$FEATURES" dataproc/month_out
    $PY dataproc/compare_outputs.py --config "$CONFIG" --spark-out dataproc/month_out --pandas-out "$EXPECTED"
  fi
} 2>&1 | tee "$OUT"
echo; echo "Saved to $OUT"
