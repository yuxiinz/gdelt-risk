#!/usr/bin/env bash
# Run the platform on the REAL GDELT feed (not a replay). Two ways to get the history:
#
#   ./live/run_live.sh atlas   the cluster published a snapshot to MongoDB Atlas
#                              (dataproc/run_publish.sh); RISK_MONGO must point at Atlas
#     1. load_snapshot.py: snapshot -> local Redis, and the cluster's config -> live/run/config.yaml
#     2. live scorer, writing new points to Atlas next to the cluster's history
#     3. producer: catches up from the snapshot time T, then follows the live feed
#
#   ./live/run_live.sh         everything local (backfill below, local MongoDB):
#     1. Spark batch on the backfilled history (period in live/config_live.yaml)
#     2. bootstrap_live.py: live state as of period.end 23:45 UTC
#     3. live scorer (Spark Structured Streaming), one micro-batch every 30 s
#     4. producer in live mode: catches up every GDELT batch published since the snapshot,
#        then polls lastupdate.txt every 60 s and publishes each new 15-minute batch
# Backfill first (once):
#   RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data .venv/bin/python slice_red_sea/fetch_filter.py events
#   RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data .venv/bin/python slice_red_sea/fetch_filter.py mentions
#   RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data .venv/bin/python slice_red_sea/portwatch_labels.py
# Needs `docker compose up -d`. Stop with: ./live/run_live.sh stop
set -euo pipefail
cd "$(dirname "$0")/.."
PY=.venv/bin/python
LOCAL_MONGO=mongodb://localhost:27017   # local modes never use $RISK_MONGO
RUN=live/run
CONFIG=live/config_live.yaml
D=live/data

if [[ "${1:-}" == "stop" ]]; then
  for f in $RUN/*.pid; do [[ -f $f ]] && kill "$(cat "$f")" 2>/dev/null || true; done
  rm -f $RUN/*.pid; echo "stopped"; exit 0
fi
mkdir -p $RUN

if [[ "${1:-}" == "atlas" ]]; then
  [[ -n "${RISK_MONGO:-}" ]] || { echo "set RISK_MONGO to the Atlas connection string (e.g. source .env)"; exit 1; }
  echo "resetting the Kafka topic and checkpoint (Atlas keeps the cluster's history)"
  $PY -c "
from kafka.admin import KafkaAdminClient
admin = KafkaAdminClient(bootstrap_servers='localhost:9092')
if 'gdelt.batches' in admin.list_topics():
    admin.delete_topics(['gdelt.batches'])
admin.close()"
  rm -rf $RUN/checkpoint
  echo "1/3 load the cluster's snapshot from Atlas into Redis"
  UNTIL=$($PY live/load_snapshot.py --config-out $RUN/config.yaml)
  CONFIG=$RUN/config.yaml
  echo "$UNTIL" > $RUN/last_stamp.txt          # producer resumes right after the snapshot
  echo "2/3 live scorer, writing to Atlas (log: $RUN/scorer.log)"
  nohup $PY stream/scorer.py --config $CONFIG --checkpoint $RUN/checkpoint --trigger-seconds 30 \
    > $RUN/scorer.log 2>&1 & echo $! > $RUN/scorer.pid
  echo "3/3 producer, live GDELT feed from $UNTIL (log: $RUN/producer.log)"
  nohup $PY live/producer.py live --config $CONFIG --state $RUN/last_stamp.txt --poll-seconds 60 \
    > $RUN/producer.log 2>&1 & echo $! > $RUN/producer.pid
  echo "dashboard (with RISK_MONGO set): RISK_CONFIG=$CONFIG RISK_TRAFFIC=$D/portwatch_daily.parquet $PY -m uvicorn serving.api:app --port 8000"
  echo "  (refresh PortWatch first if needed: RISK_CONFIG=$CONFIG RISK_DATA=$D $PY slice_red_sea/portwatch_labels.py)"
  exit 0
fi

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
$PY batch/bootstrap_live.py --mongo $LOCAL_MONGO --config $CONFIG --batch-out $RUN/batch --mentions $D/candidates/mentions \
  --counts $D/counts/events > $RUN/bootstrap.log 2>&1
tail -1 $RUN/bootstrap.log
UNTIL=$($PY -c "import redis; print(redis.Redis(decode_responses=True).get('risk:bootstrap_until'))")
echo "$UNTIL" > $RUN/last_stamp.txt          # producer resumes right after the snapshot

echo "3/4 live scorer (log: $RUN/scorer.log)"
nohup $PY stream/scorer.py --mongo $LOCAL_MONGO --config $CONFIG --checkpoint $RUN/checkpoint --trigger-seconds 30 \
  > $RUN/scorer.log 2>&1 & echo $! > $RUN/scorer.pid
echo "4/4 producer, live GDELT feed from $UNTIL (log: $RUN/producer.log)"
nohup $PY live/producer.py live --config $CONFIG --state $RUN/last_stamp.txt --poll-seconds 60 \
  > $RUN/producer.log 2>&1 & echo $! > $RUN/producer.pid
echo "dashboard: RISK_CONFIG=$CONFIG RISK_TRAFFIC=$D/portwatch_daily.parquet $PY -m uvicorn serving.api:app --port 8000"
