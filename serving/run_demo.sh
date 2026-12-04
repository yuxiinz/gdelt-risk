#!/usr/bin/env bash
# Demo of the full platform on the Red Sea slice:
#   1. Spark batch job on 2023-08-01 .. 2023-12-10 (history)
#   2. bootstrap_live.py: live state as of 2023-12-10 23:45 -> Redis / MongoDB
#   3. live scorer (Spark Structured Streaming) running, one micro-batch every 5 s
#   4. producer replays 2023-12-11 onward at PACE seconds per 15-minute batch
#   5. dashboard on http://localhost:8000
# Needs `docker compose up -d`. Stop with: ./serving/run_demo.sh stop
set -euo pipefail
cd "$(dirname "$0")/.."
PY=.venv/bin/python
LOCAL_MONGO=mongodb://localhost:27017   # local modes never use $RISK_MONGO
RUN=serving/demo_run
PACE=${PACE:-0.5}
REPLAY_END=${REPLAY_END:-2024-01-15}

if [[ "${1:-}" == "stop" ]]; then
  for f in $RUN/*.pid; do [[ -f $f ]] && kill "$(cat "$f")" 2>/dev/null || true; done
  rm -f $RUN/*.pid; echo "stopped"; exit 0
fi

mkdir -p $RUN
$PY - <<'PY'
import sys, yaml
sys.path.insert(0, '.'); from common.config import load_config
c = load_config("slice_red_sea/config.yaml")
c["period"]["end"] = "2023-12-10"
yaml.safe_dump(c, open("serving/demo_run/history.yaml", "w"))
PY

echo "resetting demo state (Redis prefix risk:, Mongo db gdelt_risk, topic gdelt.batches)"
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

D=slice_red_sea/data
echo "1/4 batch history (Spark)"
$PY batch/score_spark.py --config $RUN/history.yaml --events $D/candidates/events --mentions $D/candidates/mentions \
  --counts $D/counts/events --disruptions $D/disruptions.csv --out $RUN/batch --shuffle-partitions 16 > $RUN/batch.log 2>&1
echo "2/4 bootstrap live state"
$PY batch/bootstrap_live.py --mongo $LOCAL_MONGO --config $RUN/history.yaml --batch-out $RUN/batch --mentions $D/candidates/mentions \
  --counts $D/counts/events > $RUN/bootstrap.log 2>&1
tail -1 $RUN/bootstrap.log
echo "3/4 live scorer (logs: $RUN/scorer.log)"
nohup $PY stream/scorer.py --mongo $LOCAL_MONGO --config slice_red_sea/config.yaml --checkpoint $RUN/checkpoint --trigger-seconds 5 \
  > $RUN/scorer.log 2>&1 & echo $! > $RUN/scorer.pid
sleep 5
echo "4/4 replay 2023-12-11 .. $REPLAY_END at ${PACE}s per batch (logs: $RUN/producer.log)"
nohup $PY live/producer.py replay --config slice_red_sea/config.yaml --start 2023-12-11 --end "$REPLAY_END" --pace "$PACE" \
  > $RUN/producer.log 2>&1 & echo $! > $RUN/producer.pid
echo "dashboard: env -u RISK_MONGO $PY -m uvicorn serving.api:app --port 8000   ->  http://localhost:8000"
