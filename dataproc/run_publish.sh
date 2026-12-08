#!/usr/bin/env bash
# Publish the batch layer to MongoDB Atlas for the live machine (the cluster -> Atlas -> PC hand-off):
#   0. PortWatch daily traffic from START - 10 weeks to today, and its disruption labels
#   1. ingest START..END into the canonical layer (skip with SKIP_INGEST=1 if it is already there)
#   2. score the period with the live config (streams, series, rules) -> HDFS
#   3. bootstrap_live.py --target snapshot: the live state as of END 23:45 UTC, the score
#      history (day documents), the alerts and the PortWatch traffic -> Atlas. All writes run on the driver, i.e. on
#      this master node, so only this node's address must be in Atlas' Network Access list.
# Then on the PC:  docker compose --env-file .env --env-file compose/atlas.env up -d --build
#
#   export RISK_MONGO='mongodb+srv://USER:PASSWORD@cluster0.n27g0fr.mongodb.net/'   # not saved anywhere
#   dataproc/run_publish.sh 2026-10-01 2026-12-02
#
# START must be at least 28 days before END (baseline warm-up); a longer history gives a
# steadier long-run level. END should be recent: the PC replays END..now from GDELT.
set -euo pipefail
cd "$(dirname "$0")/.."
START=$1; END=$2
TODAY_UTC=$(date -u +%Y-%m-%d)
if [[ ! "$END" < "$TODAY_UTC" ]]; then
  echo "refusing to publish unfinished UTC date $END (must be < $TODAY_UTC UTC)" >&2
  exit 1
fi
BASE_CONFIG=${BASE_CONFIG:-live/config_live.yaml}
HDFS_BASE=${HDFS_BASE:-/user/$USER/gdelt-risk}
MONGO_DB=${RISK_MONGO_DB:-gdelt_risk}
PUBLISH_SINCE=${PUBLISH_SINCE:-}
PY=${PY:-python3}
DRIVER_PY="$PY"
if [[ -f dataproc/env.tar.gz && -x dataproc/venv/bin/python ]]; then
  DRIVER_PY=dataproc/venv/bin/python
fi
CONFIG=dataproc/config_publish_${START}_${END}.yaml
FEATURES="$HDFS_BASE/features_publish_${START}_${END}"
OUT=dataproc/publish_report.txt
PW=dataproc/publish_data          # PortWatch traffic and labels for this period (git-ignored)
[[ -n "${RISK_MONGO:-}" ]] || { echo "export RISK_MONGO (the Atlas connection string) first"; exit 1; }
"$DRIVER_PY" -c "import pymongo" 2>/dev/null || {
  echo "$DRIVER_PY is missing pymongo; install pymongo dnspython or rebuild dataproc/env.tar.gz with requirements-cluster.txt"
  exit 1
}
"$DRIVER_PY" - "$BASE_CONFIG" "$START" "$END" "$CONFIG" <<'PY'
import sys, yaml
from datetime import datetime, timezone
sys.path.insert(0, '.'); from common.config import load_config; from common.portwatch import effective_portwatch_start
c = load_config(sys.argv[1])
c["period"]["start"], c["period"]["end"] = sys.argv[2], sys.argv[3]
c["period"]["portwatch_start"] = effective_portwatch_start({**c, "period": {**c["period"], "portwatch_start": sys.argv[2]}})
c["period"]["portwatch_end"] = str(datetime.now(timezone.utc).date())
yaml.safe_dump(c, open(sys.argv[4], "w"), sort_keys=False)
PY
{
  echo "== $(date -u)  user $USER  publish $START .. $END  config $BASE_CONFIG"
  echo "   this node's address for Atlas Network Access: $(curl -s --max-time 10 https://api.ipify.org || echo unknown)"
  echo "== 0. PortWatch traffic and disruption labels"
  mkdir -p "$PW"
  PW_TMP=$(mktemp -d)
  trap 'rm -rf "$PW_TMP"' EXIT
  RISK_CONFIG="$CONFIG" RISK_DATA="$PW_TMP" "$DRIVER_PY" common/portwatch.py > "$PW_TMP/pw.log" 2>&1
  grep -vE "^\s+\{" "$PW_TMP/pw.log" || true
  [[ -s "$PW_TMP/portwatch_daily.parquet" && -f "$PW_TMP/disruptions.csv" ]] || {
    echo "PortWatch fetch produced incomplete outputs in $PW_TMP"; exit 1
  }
  mv -f "$PW_TMP/portwatch_daily.parquet" "$PW/portwatch_daily.parquet"
  mv -f "$PW_TMP/disruptions.csv" "$PW/disruptions.csv"
  rm -rf "$PW_TMP"
  if [[ ${SKIP_INGEST:-0} == 1 ]]; then
    echo "== 1. ingest skipped (SKIP_INGEST=1)"
  else
    echo "== 1. ingest"
    t=$(date +%s)
    if ! PY="$DRIVER_PY" dataproc/submit.sh batch/ingest_spark.py --start "$START" --end "$END" --out "hdfs://$HDFS_BASE" > $PW/ingest.log 2>&1; then
      tail -n 20 $PW/ingest.log; exit 1
    fi
    grep -E "files,|Error|Exception" $PW/ingest.log | grep -v GoogleCloudStorageImpl | sort -u || true
    echo "ingest seconds: $(( $(date +%s) - t ))"
  fi
  echo "== 2. score"
  t=$(date +%s)
  if ! PY="$DRIVER_PY" dataproc/submit.sh batch/score_spark.py --config "$CONFIG" \
    --events "hdfs://$HDFS_BASE/canonical/gdelt_events" --mentions "hdfs://$HDFS_BASE/canonical/gdelt_mentions" \
    --counts "hdfs://$HDFS_BASE/counts/gdelt_events" --disruptions $PW/disruptions.csv \
    --out "hdfs://$FEATURES" > $PW/score.log 2>&1; then
    grep -E "Error|Exception|Traceback" $PW/score.log | grep -v GoogleCloudStorageImpl | head -10 || tail -n 20 $PW/score.log
    exit 1
  fi
  echo "score seconds: $(( $(date +%s) - t ))"
  echo "== 3. snapshot and history -> Atlas (driver only; db $MONGO_DB${PUBLISH_SINCE:+, since $PUBLISH_SINCE})"
  t=$(date +%s)
  SINCE_ARGS=()
  [[ -n "$PUBLISH_SINCE" ]] && SINCE_ARGS=(--publish-since "$PUBLISH_SINCE")
  if ! PY="$DRIVER_PY" dataproc/submit.sh batch/bootstrap_live.py --config "$CONFIG" --target snapshot \
    --mongo-db "$MONGO_DB" "${SINCE_ARGS[@]}" \
    --batch-out "hdfs://$FEATURES" --mentions "hdfs://$HDFS_BASE/canonical/gdelt_mentions" \
    --counts "hdfs://$HDFS_BASE/counts/gdelt_events" --traffic $PW/portwatch_daily.parquet > $PW/publish.log 2>&1; then
    tail -n 20 $PW/publish.log; exit 1
  fi
  grep -E "bootstrapped|Error|Exception|Traceback" $PW/publish.log | head -5 || true
  echo "publish seconds: $(( $(date +%s) - t ))"
} 2>&1 | tee "$OUT"
echo; echo "Saved to $OUT. On the PC: docker compose --env-file .env --env-file compose/atlas.env up -d --build"
