#!/usr/bin/env bash
# Run the platform on the REAL GDELT feed (not a replay). Two ways to get the history:
#
#   ./live/run_live.sh atlas   the cluster published a snapshot to MongoDB Atlas
#                              (dataproc/run_publish.sh); RISK_MONGO must point at Atlas
#     1. load_snapshot.py: snapshot -> local Redis, and the cluster's config -> live/run/config.yaml
#     2. live scorer, writing new points to Atlas next to the cluster's history
#     3. producer: catches up from the snapshot time T, then follows the live feed
#   ./live/run_live.sh resume  after a stop or reboot: keep the Redis state and continue from the
#                              last scored batch (no cluster, no snapshot; catches up from GDELT)
#
#   ./live/run_live.sh local   everything local (backfill below, local MongoDB; resets local state)
#     1. Spark batch on the backfilled history (period in live/config_live.yaml)
#     2. bootstrap_live.py: live state as of period.end 23:45 UTC
#     3. live scorer (Spark Structured Streaming), one micro-batch every 30 s
#     4. producer in live mode: catches up every GDELT batch published since the snapshot,
#        then polls lastupdate.txt every 60 s and publishes each new 15-minute batch
# Backfill first (once):
#   RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data .venv/bin/python slice_red_sea/fetch_filter.py events
#   RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data .venv/bin/python slice_red_sea/fetch_filter.py mentions
#   RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data .venv/bin/python common/portwatch.py
# Needs `docker compose up -d`. Stop with: ./live/run_live.sh stop
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${RISK_PYTHON:-.venv/bin/python}
LOCAL_MONGO=${RISK_LOCAL_MONGO:-mongodb://localhost:27017}   # local modes never use $RISK_MONGO
REDIS_URL=${RISK_REDIS:-redis://localhost:6379/0}
REDIS_PREFIX=${RISK_REDIS_PREFIX:-risk:}
MONGO_DB=${RISK_MONGO_DB:-gdelt_risk}
KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-localhost:9092}
TOPIC_PREFIX=${RISK_TOPIC_PREFIX:-gdelt}
TOPIC="${TOPIC_PREFIX}.batches"
RUN=${RISK_RUN:-live/run}
CONFIG=${RISK_CONFIG:-live/config_live.yaml}
D=${RISK_DATA:-live/data}

CMD=${1:-}
case "$CMD" in
  atlas|resume|local|reset|stop) ;;
  -h|--help|"")
    echo "usage: $0 {atlas|resume|local|reset|stop}" >&2
    [[ -n "$CMD" ]] && exit 0 || exit 2 ;;
  *)
    echo "unknown command: $CMD (expected atlas|resume|local|reset|stop)" >&2
    exit 2 ;;
esac

if [[ "$CMD" == "stop" ]]; then
  for f in $RUN/*.pid; do [[ -f $f ]] && kill "$(cat "$f")" 2>/dev/null || true; done
  rm -f $RUN/*.pid; echo "stopped"; exit 0
fi
mkdir -p $RUN

reset_kafka() {   # the topic only carries batches in flight; the producer re-publishes from its state file
  $PY - "$KAFKA_BOOTSTRAP" "$TOPIC" <<'PY'
import sys
from kafka.admin import KafkaAdminClient
admin = KafkaAdminClient(bootstrap_servers=sys.argv[1])
if sys.argv[2] in admin.list_topics():
    admin.delete_topics([sys.argv[2]])
admin.close()
PY
  rm -rf $RUN/checkpoint
}

start_live() {   # $1 = last batch stamp already in the live state; scorer + archiver + producer continue after it
  echo "$1" > $RUN/last_stamp.txt
  echo "live scorer, writing to MongoDB (log: $RUN/scorer.log)"
  nohup $PY stream/scorer.py --config $CONFIG --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
    --redis "$REDIS_URL" --redis-prefix "$REDIS_PREFIX" --mongo-db "$MONGO_DB" \
    --history-cache "$RUN/history_cache" --checkpoint $RUN/checkpoint --trigger-seconds 30 \
    > $RUN/scorer.log 2>&1 & echo $! > $RUN/scorer.pid
  echo "live archiver, writing canonical Parquet from Kafka (log: $RUN/archiver.log)"
  nohup $PY live/archiver.py --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
    --group "${TOPIC_PREFIX}-archive" --out "$RUN/archive" > $RUN/archiver.log 2>&1 & echo $! > $RUN/archiver.pid
  echo "producer, live GDELT feed after $1 (log: $RUN/producer.log)"
  nohup $PY live/producer.py live --config $CONFIG --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
    --state $RUN/last_stamp.txt --poll-seconds 60 > $RUN/producer.log 2>&1 & echo $! > $RUN/producer.pid
  echo "dashboard: source .env && RISK_CONFIG=$CONFIG $PY -m uvicorn serving.api:app --port 8000"
}

if [[ "$CMD" == "atlas" || "$CMD" == "resume" ]]; then
  [[ -n "${RISK_MONGO:-}" ]] || { echo "set RISK_MONGO to the Atlas connection string (e.g. source .env)"; exit 1; }
  for f in $RUN/scorer.pid $RUN/archiver.pid $RUN/producer.pid; do
    if [[ -f $f ]] && kill -0 "$(cat "$f")" 2>/dev/null; then echo "already running; ./live/run_live.sh stop first"; exit 1; fi
  done
fi

if [[ "$CMD" == "atlas" ]]; then
  echo "loading the cluster's latest snapshot from Atlas into Redis (keeping local state intact on failure)"
  TMP_CFG="$RUN/config.yaml.tmp"
  UNTIL=$($PY live/load_snapshot.py --redis "$REDIS_URL" --redis-prefix "$REDIS_PREFIX" --mongo-db "$MONGO_DB" --config-out "$TMP_CFG")
  mv -f "$TMP_CFG" "$RUN/config.yaml"
  echo "resetting the Kafka topic, checkpoint and local archive (Atlas keeps the cluster's history)"
  reset_kafka
  rm -rf $RUN/archive
  CONFIG=$RUN/config.yaml
  start_live "$UNTIL"
  exit 0
fi

if [[ "$CMD" == "resume" ]]; then
  # Continue from the live state in Redis and durable Kafka offsets/checkpoints (after a stop or reboot).
  # If the Kafka topic still exists, preserve checkpoints & producer state; if Kafka was wiped,
  # clear stale checkpoints and resume producer from the last batch scored in Redis (`done`).
  [[ -f $RUN/config.yaml ]] || { echo "no $RUN/config.yaml: start once with ./live/run_live.sh atlas"; exit 1; }
  CONFIG=$RUN/config.yaml
  TOPIC_EXISTS=$($PY - "$KAFKA_BOOTSTRAP" "$TOPIC" <<'PY'
import sys
from kafka.admin import KafkaAdminClient
admin = KafkaAdminClient(bootstrap_servers=sys.argv[1])
print("1" if sys.argv[2] in admin.list_topics() else "0")
admin.close()
PY
)
  if [[ "$TOPIC_EXISTS" != "1" ]]; then
    echo "Kafka topic $TOPIC is absent; clearing stale Spark checkpoint and catching up from Redis done"
    rm -rf $RUN/checkpoint
  fi
  LAST=$($PY - "$REDIS_URL" "$REDIS_PREFIX" "$RUN/last_stamp.txt" "$TOPIC_EXISTS" <<'PY'
import sys, pathlib, redis
r = redis.Redis.from_url(sys.argv[1], decode_responses=True)
p = sys.argv[2]
until = r.get(f"{p}bootstrap_until")
done = r.smembers(f"{p}done")
state_file = pathlib.Path(sys.argv[3])
produced = state_file.read_text().strip() if (sys.argv[4] == "1" and state_file.exists()) else ""
cands = {s for s in (done | {until, produced}) if s}
print(max(cands) if until and cands else "")
PY
)
  if [[ -z "$LAST" ]]; then
    echo "the live state is not in Redis (e.g. after docker compose down -v); reload it: ./live/run_live.sh atlas"; exit 1
  fi
  if [[ "$TOPIC_EXISTS" == "1" ]]; then
    $PY - "$KAFKA_BOOTSTRAP" "$TOPIC" "$REDIS_URL" "$REDIS_PREFIX" <<'PY'
import json, sys, redis
from kafka import KafkaConsumer, TopicPartition
from common.gdelt import stamp_after
r = redis.Redis.from_url(sys.argv[3], decode_responses=True)
p = sys.argv[4]
until = r.get(f"{p}bootstrap_until")
done = r.smembers(f"{p}done")
last_scored = max({s for s in (done | {until}) if s})
c = KafkaConsumer(bootstrap_servers=sys.argv[1], consumer_timeout_ms=3000, enable_auto_commit=False)
tp = TopicPartition(sys.argv[2], 0)
c.assign([tp])
beg = c.beginning_offsets([tp]).get(tp, 0)
end = c.end_offsets([tp]).get(tp, 0)
if end > beg:
    c.seek(tp, beg)
    first = next(c, None)
    if first is not None:
        earliest_stamp = json.loads(first.value.decode("utf-8")).get("stamp", "")
        expected_next = stamp_after(last_scored)
        if earliest_stamp and earliest_stamp > expected_next:
            c.close()
            sys.exit(f"Kafka retention gap: last scored batch is {last_scored} (expected >= {expected_next}), "
                     f"but earliest message remaining in {sys.argv[2]} is {earliest_stamp}. "
                     f"Reload from a newer snapshot (`./live/run_live.sh atlas`) or replay from archive/GDELT.")
c.close()
PY
  fi
  echo "resuming after $LAST"
  start_live "$LAST"
  exit 0
fi

if [[ "$CMD" == "reset" ]]; then
  echo "resetting live state (Redis prefix $REDIS_PREFIX, Mongo db $MONGO_DB, topic $TOPIC)"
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
  rm -rf $RUN/checkpoint $RUN/batch $RUN/archive
  echo "reset complete"; exit 0
fi

# local mode: explicit reset + batch + live start
echo "resetting live state (Redis prefix $REDIS_PREFIX, Mongo db $MONGO_DB, topic $TOPIC)"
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
rm -rf $RUN/checkpoint $RUN/batch $RUN/archive

echo "1/4 batch on history (Spark)"
$PY batch/score_spark.py --config $CONFIG --events $D/candidates/events --mentions $D/candidates/mentions \
  --counts $D/counts/events --disruptions $D/disruptions.csv --out $RUN/batch --shuffle-partitions 16 > $RUN/batch.log 2>&1
echo "2/4 bootstrap live state"
$PY batch/bootstrap_live.py --mongo "$LOCAL_MONGO" --mongo-db "$MONGO_DB" --redis "$REDIS_URL" --redis-prefix "$REDIS_PREFIX" \
  --config $CONFIG --batch-out $RUN/batch --mentions $D/candidates/mentions --counts $D/counts/events > $RUN/bootstrap.log 2>&1
tail -1 $RUN/bootstrap.log
UNTIL=$($PY -c "import sys, redis; print(redis.Redis.from_url(sys.argv[1], decode_responses=True).get(sys.argv[2] + 'bootstrap_until'))" "$REDIS_URL" "$REDIS_PREFIX")
echo "$UNTIL" > $RUN/last_stamp.txt          # producer resumes right after the snapshot

echo "3/4 live scorer + archiver (logs: $RUN/scorer.log, $RUN/archiver.log)"
nohup $PY stream/scorer.py --mongo "$LOCAL_MONGO" --mongo-db "$MONGO_DB" --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
  --redis "$REDIS_URL" --redis-prefix "$REDIS_PREFIX" --config $CONFIG --history-cache "$RUN/history_cache" \
  --checkpoint $RUN/checkpoint --trigger-seconds 30 > $RUN/scorer.log 2>&1 & echo $! > $RUN/scorer.pid
nohup $PY live/archiver.py --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
  --group "${TOPIC_PREFIX}-archive" --out "$RUN/archive" > $RUN/archiver.log 2>&1 & echo $! > $RUN/archiver.pid
echo "4/4 producer, live GDELT feed from $UNTIL (log: $RUN/producer.log)"
nohup $PY live/producer.py live --config $CONFIG --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
  --state $RUN/last_stamp.txt --poll-seconds 60 > $RUN/producer.log 2>&1 & echo $! > $RUN/producer.pid
echo "dashboard: env -u RISK_MONGO RISK_CONFIG=$CONFIG RISK_TRAFFIC=$D/portwatch_daily.parquet $PY -m uvicorn serving.api:app --port 8000"
