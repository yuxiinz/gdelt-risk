#!/usr/bin/env bash
# Backtest over the canonical layer (download it first: run_ingest.sh), for all platform locations:
#   0. PortWatch traffic and disruption labels, GDACS hazards (on the master, which has internet)
#   1. score the period twice: both GDELT streams, and English only (the live setting)
#   2. evaluate every rule variant (common/rules.yaml `evaluation`) against every disruption:
#      recall, precisions, lead times, random and article-count baselines, tune / test splits
#
#   nohup env SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_backtest.sh 2022-01-01 2026-12-02 > ~/backtest.log 2>&1 &
#
# Results (small CSVs) in dataproc/backtest/<streams>/: metrics.csv, alerts.csv, disruptions.csv.
set -euo pipefail
cd "$(dirname "$0")/.."
START=$1; END=$2
BASE_CONFIG=${BASE_CONFIG:-live/config_live.yaml}
HDFS_BASE=${HDFS_BASE:-/user/$USER/gdelt-risk}
if [[ -z "${PY:-}" && -f dataproc/env.tar.gz && -x dataproc/venv/bin/python ]]; then
  PY=dataproc/venv/bin/python
else
  PY=${PY:-python3}
fi
OUT=dataproc/backtest
mkdir -p $OUT/inputs
{
  echo "== $(date -u)  backtest $START .. $END  locations from $BASE_CONFIG"
  echo "== 0. PortWatch labels and GDACS hazards"
  "$PY" - "$BASE_CONFIG" "$START" "$END" "$OUT/inputs/config.yaml" <<'PY'
import sys
from datetime import datetime, timezone
sys.path.insert(0, "."); from common.config import load_config, dump_config
from common.portwatch import effective_portwatch_start
c = load_config(sys.argv[1])
c["period"] = {"start": sys.argv[2], "end": sys.argv[3],
               "portwatch_start": sys.argv[2], "portwatch_end": str(datetime.now(timezone.utc).date())}
c["period"]["portwatch_start"] = effective_portwatch_start(c)
dump_config(c, sys.argv[4])
PY
  IN_TMP=$(mktemp -d)
  trap 'rm -rf "$IN_TMP"' EXIT
  RISK_CONFIG="$OUT/inputs/config.yaml" RISK_DATA="$IN_TMP" "$PY" common/portwatch.py > "$IN_TMP/pw.log" 2>&1
  grep -vE "^\s+\{" "$IN_TMP/pw.log" || true
  [[ -s "$IN_TMP/portwatch_daily.parquet" && -f "$IN_TMP/disruptions.csv" ]] || {
    echo "PortWatch fetch produced incomplete outputs"; exit 1
  }
  mv -f "$IN_TMP/portwatch_daily.parquet" "$OUT/inputs/portwatch_daily.parquet"
  mv -f "$IN_TMP/disruptions.csv" "$OUT/inputs/disruptions.csv"
  rm -rf "$IN_TMP"
  GDACS_RANGE="$START $END"
  if [[ ! -s "$OUT/inputs/gdacs.csv" || ! -f "$OUT/inputs/gdacs.range" || "$(cat "$OUT/inputs/gdacs.range")" != "$GDACS_RANGE" ]]; then
    "$PY" tools/fetch_gdacs.py --start "$START" --end "$END" --out "$OUT/inputs/gdacs.csv.tmp" 2>&1 | tail -5
    mv -f "$OUT/inputs/gdacs.csv.tmp" "$OUT/inputs/gdacs.csv"
    printf '%s' "$GDACS_RANGE" > "$OUT/inputs/gdacs.range"
  fi
  for STREAMS in "english,translated" "english"; do
    NAME=${STREAMS//,/+}
    CONFIG=$OUT/inputs/config_$NAME.yaml
    $PY -c "
import sys; sys.path.insert(0, '.'); from common.config import load_config, dump_config
c = load_config('$OUT/inputs/config.yaml'); c['streams'] = '$STREAMS'.split(','); dump_config(c, '$CONFIG')"
    FEATURES="$HDFS_BASE/backtest_${START}_${END}_$NAME"
    echo "== 1. score, streams $STREAMS"
    t=$(date +%s)
    LOG=$OUT/$NAME/score.log
    mkdir -p "$OUT/$NAME"
    if ! SPARK_SHUFFLE_PARTITIONS=${SPARK_SHUFFLE_PARTITIONS:-128} dataproc/submit.sh batch/score_spark.py --config "$CONFIG" \
      --events "hdfs://$HDFS_BASE/canonical/gdelt_events" --mentions "hdfs://$HDFS_BASE/canonical/gdelt_mentions" \
      --counts "hdfs://$HDFS_BASE/counts/gdelt_events" --disruptions $OUT/inputs/disruptions.csv \
      --out "hdfs://$FEATURES" > "$LOG" 2>&1; then
      grep -E "Error|Exception|Traceback" "$LOG" | grep -v GoogleCloudStorageImpl | head -10 || tail -n 20 "$LOG"
      exit 1
    fi
    echo "score seconds: $(( $(date +%s) - t ))"
    echo "== 2. evaluate, streams $STREAMS"
    dataproc/submit.sh batch/evaluate_spark.py --config "$CONFIG" --batch-out "hdfs://$FEATURES" \
      --disruptions $OUT/inputs/disruptions.csv --gdacs $OUT/inputs/gdacs.csv \
      --counts "hdfs://$HDFS_BASE/counts/gdelt_events" --out $OUT/$NAME 2>&1 \
      | grep -vE "WARN|INFO|^\s*$|setLogLevel|log4j" | tail -20
  done
  echo "== done $(date -u)"
} 2>&1 | tee dataproc/backtest_report.txt
