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
# Optional second Kafka consumer: live/archiver.py keeps a local Parquet copy of every batch in $RUN/archive.
# Off by default: the full archive lives in HDFS on the cluster (the runner's daily ingest, common/tasks.py).
ARCHIVE=${RISK_ARCHIVE:-0}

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
  # the watchdog first, or it would see the scorer exit and restart everything
  [[ -f $RUN/watchdog.wpid ]] && kill "$(cat $RUN/watchdog.wpid)" 2>/dev/null || true
  rm -f $RUN/watchdog.wpid
  for f in $RUN/*.pid; do [[ -f $f ]] && kill "$(cat "$f")" 2>/dev/null || true; done
  rm -f $RUN/*.pid; echo "stopped"; exit 0
fi
mkdir -p $RUN

reset_kafka() {   # the topic only carries batches in flight; the producer re-publishes from its state file
  $PY - "$KAFKA_BOOTSTRAP" "$TOPIC" <<'PY'
import sys, time
from kafka.admin import KafkaAdminClient
admin = KafkaAdminClient(bootstrap_servers=sys.argv[1])
if sys.argv[2] in admin.list_topics():
    admin.delete_topics([sys.argv[2]])
    deadline = time.time() + 15
    while time.time() < deadline and sys.argv[2] in admin.list_topics():
        time.sleep(0.5)
admin.close()
PY
  rm -rf $RUN/checkpoint
}

start_archiver() {
  [[ "$ARCHIVE" == "1" ]] || return 0
  echo "live archiver, writing canonical Parquet from Kafka (log: $RUN/archiver.log)"
  nohup $PY live/archiver.py --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
    --group "${TOPIC_PREFIX}-archive" --out "$RUN/archive" > $RUN/archiver.log 2>&1 & echo $! > $RUN/archiver.pid
}

start_live() {   # $1 = last batch stamp already in the live state; scorer (+ archiver) + producer continue after it
  echo "$1" > $RUN/last_stamp.txt
  echo "live scorer, writing to MongoDB (log: $RUN/scorer.log)"
  nohup $PY stream/scorer.py --config $CONFIG --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
    --redis "$REDIS_URL" --redis-prefix "$REDIS_PREFIX" --mongo-db "$MONGO_DB" \
    --history-cache "$RUN/history_cache" --checkpoint $RUN/checkpoint --trigger-seconds "${RISK_TRIGGER_SECONDS:-30}" \
    > $RUN/scorer.log 2>&1 & echo $! > $RUN/scorer.pid
  start_archiver
  echo "producer, live GDELT feed after $1 (log: $RUN/producer.log)"
  nohup $PY live/producer.py live --config $CONFIG --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
    --state $RUN/last_stamp.txt --poll-seconds "${RISK_POLL_SECONDS:-60}" > $RUN/producer.log 2>&1 & echo $! > $RUN/producer.pid
  start_watchdog
  echo "dashboard: source .env && RISK_CONFIG=$CONFIG $PY -m uvicorn serving.api:app --port 8000"
}

start_watchdog() {   # if the scorer stops (e.g. its gap guard after a lost batch), recover without a person:
  # stop the rest, drop the Kafka topic and resume from the last contiguously scored batch, so the
  # producer re-publishes the missing one. At most WATCHDOG_MAX rapid restarts, then it gives up and logs.
  local restarts=${RISK_WATCHDOG_RESTARTS:-0}
  local max_restarts=${RISK_WATCHDOG_MAX:-${WATCHDOG_MAX:-5}}
  local reset_after=${RISK_WATCHDOG_RESET_SECONDS:-3600}
  nohup bash -c "
    started=\$(date +%s)
    while kill -0 \$(cat $RUN/scorer.pid 2>/dev/null) 2>/dev/null; do sleep 60; done
    restarts=$restarts
    if (( \$(date +%s) - started >= $reset_after )); then restarts=0; fi
    echo \"\$(date -u) scorer stopped (see $RUN/scorer.log); restart \$((restarts + 1)) of $max_restarts\"
    if (( restarts >= $max_restarts )); then echo 'giving up: restart by hand'; exit 1; fi
    for f in $RUN/producer.pid $RUN/archiver.pid; do [[ -f \$f ]] && kill \$(cat \$f) 2>/dev/null; done
    rm -f $RUN/*.pid $RUN/watchdog.wpid
    RISK_WATCHDOG_RESTARTS=\$((restarts + 1)) RISK_FORCE_REPLAY=1 exec ./live/run_live.sh resume
  " >> $RUN/watchdog.log 2>&1 & echo $! > $RUN/watchdog.wpid
}

if [[ "$CMD" == "atlas" || "$CMD" == "resume" ]]; then
  [[ -n "${RISK_MONGO:-}" ]] || { echo "set RISK_MONGO to the Atlas connection string (e.g. source .env)"; exit 1; }
  for f in $RUN/scorer.pid $RUN/archiver.pid $RUN/producer.pid; do
    if [[ -f $f ]] && kill -0 "$(cat "$f")" 2>/dev/null; then echo "already running; ./live/run_live.sh stop first"; exit 1; fi
  done
  [[ -f $RUN/watchdog.wpid ]] && kill "$(cat "$RUN/watchdog.wpid")" 2>/dev/null || true
  rm -f $RUN/watchdog.wpid
fi

if [[ "$CMD" == "atlas" ]]; then
  echo "loading the cluster's latest snapshot from Atlas into Redis (keeping local state intact on failure)"
  UNTIL=$($PY live/load_snapshot.py --redis "$REDIS_URL" --redis-prefix "$REDIS_PREFIX" --mongo-db "$MONGO_DB" --config-out "$RUN/config.yaml")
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
  if [[ "${RISK_FORCE_REPLAY:-0}" == "1" && "$TOPIC_EXISTS" == "1" ]]; then
    echo "replaying from the last contiguously scored batch (watchdog restart)"
    reset_kafka
    TOPIC_EXISTS=0
  fi
  if [[ "$TOPIC_EXISTS" != "1" ]]; then
    echo "Kafka topic $TOPIC is absent; clearing stale Spark checkpoint and catching up from Redis done"
    rm -rf $RUN/checkpoint
  fi
  LAST=$($PY - "$KAFKA_BOOTSTRAP" "$TOPIC" "$REDIS_URL" "$REDIS_PREFIX" "$RUN/last_stamp.txt" "$TOPIC_EXISTS" <<'PY'
import json, pathlib, sys, redis
from kafka import KafkaConsumer, TopicPartition
from common.gdelt import stamp_after

r = redis.Redis.from_url(sys.argv[3], decode_responses=True)
p = sys.argv[4]
until = r.get(f"{p}bootstrap_until")
if not until:
    sys.exit(0)
until = max(until, r.get(f"{p}done_floor") or "")   # older scored stamps are folded into done_floor
done = r.smembers(f"{p}done")
# Walk contiguously from `until` so any unscored gap inside `done` stops recovery cleanly.
last_contiguous = until
while stamp_after(last_contiguous) in done:
    last_contiguous = stamp_after(last_contiguous)
max_done = max(done | {until})
if max_done > last_contiguous:
    sys.exit(f"GAP: contiguous scored history ends at {last_contiguous}, but later stamp {max_done} exists in Redis done")

state_file = pathlib.Path(sys.argv[5])
produced = state_file.read_text().strip() if state_file.exists() else ""
topic_exists = sys.argv[6] == "1"
if not topic_exists:
    print(last_contiguous)
    sys.exit(0)

c = KafkaConsumer(bootstrap_servers=sys.argv[1], consumer_timeout_ms=3000, enable_auto_commit=False)
tp = TopicPartition(sys.argv[2], 0)
c.assign([tp])
beg = c.beginning_offsets([tp]).get(tp, 0)
end = c.end_offsets([tp]).get(tp, 0)
if end <= beg:
    c.close()
    # Topic is empty: never advance producer past the last contiguously scored batch.
    print(last_contiguous)
    sys.exit(0)

c.seek(tp, beg)
first_msg = next(c, None)
c.seek(tp, end - 1)
last_msg = next(c, None)
c.close()
if first_msg is None or last_msg is None:
    print(last_contiguous)
    sys.exit(0)

first_val = json.loads(first_msg.value.decode("utf-8"))
earliest_stamp = first_val.get("stamp", "")
expected_next = stamp_after(last_contiguous)
if earliest_stamp > expected_next:
    sys.exit(f"GAP: Kafka retention gap — last contiguous scored is {last_contiguous} (need >= {expected_next}), "
             f"earliest message in {sys.argv[2]} is {earliest_stamp}. Reload snapshot (`./live/run_live.sh atlas`) or replay.")
if earliest_stamp == expected_next and not (first_val.get("kind") == "events" and int(first_val.get("chunk", -1)) == 0):
    sys.exit(f"GAP: partial first batch in {sys.argv[2]} for {expected_next} "
             f"(earliest message is kind={first_val.get('kind')}, chunk={first_val.get('chunk')}). "
             f"Reload snapshot (`./live/run_live.sh atlas`) or replay.")

latest_in_kafka = json.loads(last_msg.value.decode("utf-8")).get("stamp", "")
if produced and produced > last_contiguous and latest_in_kafka >= produced:
    print(produced)
else:
    print(last_contiguous)
PY
) || { echo "$LAST" >&2; exit 1; }
  if [[ -z "$LAST" ]]; then
    echo "the live state is not in Redis (e.g. after docker compose down -v); reload it: ./live/run_live.sh atlas"; exit 1
  fi
  echo "resuming after $LAST"
  start_live "$LAST"
  exit 0
fi

if [[ "$CMD" == "reset" ]]; then
  for f in $RUN/scorer.pid $RUN/archiver.pid $RUN/producer.pid; do
    if [[ -f $f ]] && kill -0 "$(cat "$f")" 2>/dev/null; then echo "already running; ./live/run_live.sh stop first"; exit 1; fi
  done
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
for f in $RUN/scorer.pid $RUN/archiver.pid $RUN/producer.pid; do
  if [[ -f $f ]] && kill -0 "$(cat "$f")" 2>/dev/null; then echo "already running; ./live/run_live.sh stop first"; exit 1; fi
done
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

echo "3/4 live scorer (log: $RUN/scorer.log)"
nohup $PY stream/scorer.py --mongo "$LOCAL_MONGO" --mongo-db "$MONGO_DB" --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
  --redis "$REDIS_URL" --redis-prefix "$REDIS_PREFIX" --config $CONFIG --history-cache "$RUN/history_cache" \
  --checkpoint $RUN/checkpoint --trigger-seconds 30 > $RUN/scorer.log 2>&1 & echo $! > $RUN/scorer.pid
start_archiver
echo "4/4 producer, live GDELT feed from $UNTIL (log: $RUN/producer.log)"
nohup $PY live/producer.py live --config $CONFIG --bootstrap "$KAFKA_BOOTSTRAP" --topic-prefix "$TOPIC_PREFIX" \
  --state $RUN/last_stamp.txt --poll-seconds 60 > $RUN/producer.log 2>&1 & echo $! > $RUN/producer.pid
echo "dashboard: env -u RISK_MONGO RISK_CONFIG=$CONFIG RISK_TRAFFIC=$D/portwatch_daily.parquet $PY -m uvicorn serving.api:app --port 8000"
