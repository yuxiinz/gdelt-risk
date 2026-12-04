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
PY=${RISK_PYTHON:-.venv/bin/python}
LOCAL_MONGO=${RISK_LOCAL_MONGO:-mongodb://localhost:27017}   # local modes never use $RISK_MONGO
REDIS_URL=${RISK_REDIS:-redis://localhost:6379/0}
REDIS_PREFIX=${RISK_REDIS_PREFIX:-demo:}
MONGO_DB=${RISK_MONGO_DB:-gdelt_risk_demo}
KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-localhost:9092}
TOPIC_PREFIX=${RISK_TOPIC_PREFIX:-gdelt_demo}
TOPIC="${TOPIC_PREFIX}.batches"
RUN=${RISK_DEMO_RUN:-serving/demo_run}
D=${SLICE_DATA:-slice_red_sea/data}
DEMO_CONFIG=${DEMO_CONFIG:-slice_red_sea/config.yaml}
HISTORY_END=${HISTORY_END:-2023-12-10}
REPLAY_START=${REPLAY_START:-2023-12-11}
PACE=${PACE:-0.5}
REPLAY_END=${REPLAY_END:-2024-01-15}

case "${1:-}" in
  "") ;;
  stop)
    for f in $RUN/*.pid; do [[ -f $f ]] && kill "$(cat "$f")" 2>/dev/null || true; done
    rm -f $RUN/*.pid; echo "stopped"; exit 0 ;;
  *)
    echo "usage: $0 [stop]" >&2
    exit 2 ;;
esac

mkdir -p $RUN
for f in $RUN/scorer.pid $RUN/producer.pid; do
  if [[ -f $f ]] && kill -0 "$(cat "$f")" 2>/dev/null; then echo "demo already running; ./serving/run_demo.sh stop first"; exit 1; fi
done
$PY - "$DEMO_CONFIG" "$HISTORY_END" "$RUN/history.yaml" <<'PY'
import sys, yaml
sys.path.insert(0, '.'); from common.config import load_config
c = load_config(sys.argv[1])
c["period"]["end"] = sys.argv[2]
yaml.safe_dump(c, open(sys.argv[3], "w"))
PY

echo "resetting demo state (Redis prefix $REDIS_PREFIX, Mongo db $MONGO_DB, topic $TOPIC)"
$PY - "$REDIS_URL" "$REDIS_PREFIX" "$LOCAL_MONGO" "$MONGO_DB" "$KAFKA_BOOTSTRAP" "$TOPIC" <<'PY'
import sys, redis
from pymongo import MongoClient
from kafka.admin import KafkaAdminClient
r = redis.Redis.from_url(sys.argv[1])
for key in r.scan_iter(f"{sys.argv[2]}*", count=10000):
    r.delete(key)
MongoClient(sys.argv[3]).drop_database(sys.argv[4])
admin = KafkaAdminClient(bootstrap_servers=sys.argv[5])
if sys.argv[6] in admin.list_topics():
    admin.delete_topics([sys.argv[6]])
admin.close()
PY
rm -rf $RUN/checkpoint $RUN/batch

echo "1/4 batch history (Spark)"
$PY batch/score_spark.py --config $RUN/history.yaml --events $D/candidates/events --mentions $D/candidates/mentions \
  --counts $D/counts/events --disruptions $D/disruptions.csv --out $RUN/batch --shuffle-partitions 16 > $RUN/batch.log 2>&1
echo "2/4 bootstrap live state"
$PY batch/bootstrap_live.py --mongo "$LOCAL_MONGO" --mongo-db "$MONGO_DB" --redis "$REDIS_URL" --redis-prefix "$REDIS_PREFIX" \
  --config $RUN/history.yaml --batch-out $RUN/batch --mentions $D/candidates/mentions --counts $D/counts/events > $RUN/bootstrap.log 2>&1
tail -1 $RUN/bootstrap.log
echo "3/4 live scorer (logs: $RUN/scorer.log)"
nohup $PY stream/scorer.py --mongo "$LOCAL_MONGO" --mongo-db "$MONGO_DB" --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
  --redis "$REDIS_URL" --redis-prefix "$REDIS_PREFIX" --config "$DEMO_CONFIG" --checkpoint $RUN/checkpoint --trigger-seconds 5 \
  > $RUN/scorer.log 2>&1 & echo $! > $RUN/scorer.pid
sleep 5
echo "4/4 replay $REPLAY_START .. $REPLAY_END at ${PACE}s per batch (logs: $RUN/producer.log)"
nohup $PY live/producer.py replay --config "$DEMO_CONFIG" --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
  --data "$D" --start "$REPLAY_START" --end "$REPLAY_END" --pace "$PACE" > $RUN/producer.log 2>&1 & echo $! > $RUN/producer.pid
echo "dashboard: env -u RISK_MONGO RISK_CONFIG=$DEMO_CONFIG RISK_TRAFFIC=$D/portwatch_daily.parquet RISK_REDIS_PREFIX=$REDIS_PREFIX RISK_MONGO_DB=$MONGO_DB $PY -m uvicorn serving.api:app --port 8000   ->  http://localhost:8000"
