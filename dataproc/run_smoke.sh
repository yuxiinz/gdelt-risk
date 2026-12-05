#!/usr/bin/env bash
# Smallest end-to-end run on NYU Dataproc. Needs only the code (no uploaded data):
#   1. the cluster downloads 2 days of real GDELT into HDFS (batch/ingest_spark.py on YARN)
#   2. scores them on YARN                                      -> hdfs .../smoke/yarn_out
#   3. scores the same HDFS data again with Spark local[2] on this node -> local copy
#   4. compares 2 and 3 point by point (cluster executors must give the local result)
# Writes dataproc/smoke_report.txt (send it back). About 10-15 min incl. autoscaling.
set -euo pipefail
cd "$(dirname "$0")/.."
START=${START:-2023-12-14}; END=${END:-2023-12-15}
HDFS_BASE=${HDFS_BASE:-/user/$USER/gdelt-risk}
PY=${PY:-$([[ -x dataproc/venv/bin/python ]] && echo dataproc/venv/bin/python || echo python3)}
OUT=dataproc/smoke_report.txt
CONFIG=dataproc/config_smoke.yaml
$PY - "$START" "$END" "$CONFIG" <<'PY'
import sys, yaml
sys.path.insert(0, '.'); from common.config import load_config
c = load_config("slice_red_sea/config.yaml")
c["period"]["start"], c["period"]["end"] = sys.argv[1], sys.argv[2]
yaml.safe_dump(c, open(sys.argv[3], "w"))
PY
# The case-study labels cover PortWatch 2023-01-01..2024-06-30 (Bab el-Mandeb, Suez): outside it the
# summary's lead times would be wrong, so score_spark.py skips the summary.
LABEL_ARGS=()
if [[ ! "$START" < 2023-01-01 && ! "$END" > 2024-06-30 ]]; then LABEL_ARGS=(--disruptions slice_red_sea/data/disruptions.csv); fi
SCORE_ARGS=(--config "$CONFIG" --events "hdfs://$HDFS_BASE/smoke/canonical/gdelt_events"
            --mentions "hdfs://$HDFS_BASE/smoke/canonical/gdelt_mentions"
            --counts "hdfs://$HDFS_BASE/smoke/counts/gdelt_events" ${LABEL_ARGS[@]+"${LABEL_ARGS[@]}"})
{
  echo "== $(date -u)  user $USER  range $START .. $END"
  echo "== 1. ingest on YARN (first job may wait 3-5 min for autoscaling)"
  t=$(date +%s)
  INGEST_LOG=$(mktemp)
  if ! dataproc/submit.sh batch/ingest_spark.py --start "$START" --end "$END" --out "hdfs://$HDFS_BASE/smoke" > "$INGEST_LOG" 2>&1; then
    tail -n 20 "$INGEST_LOG"
    rm -f "$INGEST_LOG"
    exit 1
  fi
  grep -E "files,|Error|Exception|accepted any resources" "$INGEST_LOG" | sort -u || true
  rm -f "$INGEST_LOG"
  echo "ingest seconds: $(( $(date +%s) - t ))"
  hdfs dfs -du -s -h "$HDFS_BASE/smoke/canonical/gdelt_events" "$HDFS_BASE/smoke/canonical/gdelt_mentions"

  echo "== 2. score on YARN"
  t=$(date +%s)
  dataproc/submit.sh batch/score_spark.py "${SCORE_ARGS[@]}" --out "hdfs://$HDFS_BASE/smoke/yarn_out" 2>&1 \
    | grep -vE "^\s*$|WARN|INFO" | tail -12
  echo "yarn score seconds: $(( $(date +%s) - t ))"

  echo "== 3. score again with local[2] on this node"
  t=$(date +%s)
  LOCAL_LOG=$(mktemp)
  if ! SPARK_MASTER='local[2]' dataproc/submit.sh batch/score_spark.py "${SCORE_ARGS[@]}" \
       --out "file://$PWD/dataproc/smoke_local_out" > "$LOCAL_LOG" 2>&1; then
    tail -n 20 "$LOCAL_LOG"
    rm -f "$LOCAL_LOG"
    exit 1
  fi
  grep -E "Error|Exception" "$LOCAL_LOG" | head -5 || true
  rm -f "$LOCAL_LOG"
  echo "local score seconds: $(( $(date +%s) - t ))"

  echo "== 4. compare"
  rm -rf dataproc/smoke_yarn_out
  hdfs dfs -get "$HDFS_BASE/smoke/yarn_out" dataproc/smoke_yarn_out
  $PY dataproc/compare_outputs.py --config "$CONFIG" --spark-out dataproc/smoke_yarn_out \
    --spark-ref dataproc/smoke_local_out
} 2>&1 | tee "$OUT"
echo; echo "Saved to $OUT"
