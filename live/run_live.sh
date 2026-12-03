#!/usr/bin/env bash
# Run the platform on the REAL GDELT feed (not a replay):
#   1. Spark batch on the backfilled history (period in live/config_live.yaml)
#   2. bootstrap_live.py: live state as of period.end 23:45 UTC
#   3. live scorer (Spark Structured Streaming), one micro-batch every 30 s
#   4. producer in live mode: catches up every GDELT batch published since the snapshot,
#      then polls lastupdate.txt every 60 s and publishes each new 15-minute batch
# Backfill first (once):
#   RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data .venv/bin/python slice_red_sea/fetch_filter.py events
#   RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data .venv/bin/python slice_red_sea/fetch_filter.py mentions
#   RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data .venv/bin/python slice_red_sea/portwatch_labels.py
# Needs `docker compose up -d`. Stop with: ./live/run_live.sh stop
set -euo pipefail
cd "$(dirname "$0")/.."
PY=.venv/bin/python
RUN=live/run
CONFIG=live/config_live.yaml
D=live/data

if [[ "${1:-}" == "stop" ]]; then
  for f in $RUN/*.pid; do [[ -f $f ]] && kill "$(cat "$f")" 2>/dev/null || true; done
  rm -f $RUN/*.pid; echo "stopped"; exit 0
fi
mkdir -p $RUN

echo "resetting live state (Redis prefix risk:, Mongo db gdelt_risk, topic gdelt.batches)"
$PY - <<'PY'
import redis
from pymongo import MongoClient
from kafka.admin import KafkaAdminClient
r = redis.Redis()
for key in r.scan_iter("risk:*", count=10000):
    r.delete(key)
MongoClient().drop_database("gdelt_risk")
admin = KafkaAdminClient(bootstrap_servers="localhost:9092")
if "gdelt.batches" in admin.list_topics():
    admin.delete_topics(["gdelt.batches"])
admin.close()
PY
rm -rf $RUN/checkpoint $RUN/batch

echo "1/4 batch on history (Spark)"
$PY batch/score_spark.py --config $CONFIG --events $D/candidates/events --mentions $D/candidates/mentions \
  --counts $D/counts/events --disruptions $D/disruptions.csv --out $RUN/batch --shuffle-partitions 16 > $RUN/batch.log 2>&1
echo "2/4 bootstrap live state"
$PY batch/bootstrap_live.py --config $CONFIG --batch-out $RUN/batch --mentions $D/candidates/mentions \
  --counts $D/counts/events > $RUN/bootstrap.log 2>&1
tail -1 $RUN/bootstrap.log
UNTIL=$($PY -c "import redis; print(redis.Redis(decode_responses=True).get('risk:bootstrap_until'))")
echo "$UNTIL" > $RUN/last_stamp.txt          # producer resumes right after the snapshot

echo "3/4 live scorer (log: $RUN/scorer.log)"
nohup $PY stream/scorer.py --config $CONFIG --checkpoint $RUN/checkpoint --trigger-seconds 30 \
  > $RUN/scorer.log 2>&1 & echo $! > $RUN/scorer.pid
echo "4/4 producer, live GDELT feed from $UNTIL (log: $RUN/producer.log)"
nohup $PY live/producer.py live --config $CONFIG --state $RUN/last_stamp.txt --poll-seconds 60 \
  > $RUN/producer.log 2>&1 & echo $! > $RUN/producer.pid
echo "dashboard: RISK_CONFIG=$CONFIG RISK_TRAFFIC=$D/portwatch_daily.parquet $PY -m uvicorn serving.api:app --port 8000"
