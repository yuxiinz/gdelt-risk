"""Spark Structured Streaming scorer: Kafka -> per-location risk scores -> MongoDB / Redis.

Each micro-batch (foreachBatch):
  1. Spark parses the chunk envelopes, explodes rows, and runs the SAME event preparation
     and location join as the batch job (batch.score_spark.prepare_events / assign_locations).
  2. Spark keeps only mentions of registered events (Redis registry + this micro-batch's events).
  3. The driver applies the (small) results to LiveState in GDELT timestamp order and scores
     every batch whose marker has arrived. Rules and decisions come from common.scoring.

Kafka offsets and the Spark checkpoint give replay after a crash; LiveState makes
re-delivered chunks and batches idempotent.

    .venv/bin/python stream/scorer.py                       # keep running, poll every 30 s
    .venv/bin/python stream/scorer.py --once                # process what is in Kafka, then exit
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from collections import defaultdict
from pathlib import Path

import redis
import yaml
from pymongo import MongoClient
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from batch.score_spark import assign_locations, locations_frame, prepare_events, ship_common  # noqa: E402
from common.config import load_config  # noqa: E402
from common.gdelt import EVENT_KEEP, MENTION_KEEP, STREAMS, config_streams  # noqa: E402
from common.score_store import DEFAULT_MONGO_DB, DEFAULT_REDIS_PREFIX, DEFAULT_TOPIC_PREFIX  # noqa: E402
from live.producer import ensure_topics  # noqa: E402
from stream.state import LiveState  # noqa: E402

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


def envelope(fields: list[str]) -> T.StructType:
    row = T.StructType([T.StructField(f, T.StringType()) for f in fields])
    return T.StructType([T.StructField("stamp", T.StringType()), T.StructField("stream", T.StringType()),
                         T.StructField("chunk", T.IntegerType()), T.StructField("n_chunks", T.IntegerType()),
                         T.StructField("rows", T.ArrayType(row))])


MARKER = T.StructType([T.StructField("stamp", T.StringType()), T.StructField("global_events", T.LongType()),
                       T.StructField("streams", T.ArrayType(T.StringType()))])


def build_session(shuffle_partitions: int) -> SparkSession:
    builder = SparkSession.builder
    if "PYSPARK_GATEWAY_PORT" not in os.environ:
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        builder = builder.master("local[*]")
    spark = (builder.appName("gdelt-risk-stream")
             .config("spark.jars.packages", KAFKA_PACKAGE)
             # Spark ships commons-logging; a pom-only copy in ~/.m2 otherwise breaks resolution
             .config("spark.jars.excludes", "commons-logging:commons-logging")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    ship_common(spark)
    return spark


class Handler:
    def __init__(self, spark: SparkSession, config: dict, state: LiveState) -> None:
        self.spark, self.config, self.state = spark, config, state
        self.rules = config["rules"]
        self.streams = config_streams(config)
        self.locations = locations_frame(spark, config).cache()
        self.scored = 0

    def chunks(self, frame: DataFrame, topic: str, fields: list[str]):
        parsed = (frame.where(F.col("kind") == topic)
                  .select(F.from_json("value", envelope(fields)).alias("m")).select("m.*"))
        all_rows = parsed.select("stamp", "stream", "chunk", "n_chunks").collect()
        names = {f"{topic}|{r.stamp}|{r.stream}|{r.chunk}": r for r in all_rows}
        meta_by_stamp: dict[str, dict[tuple[str, str], tuple[set[int], int | None]]] = defaultdict(dict)
        for r in all_rows:
            seen, exp = meta_by_stamp[r.stamp].get((topic, r.stream), (set(), None))
            if r.chunk is not None:
                seen.add(int(r.chunk))
            if r.n_chunks is not None:
                exp = int(r.n_chunks)
            meta_by_stamp[r.stamp][(topic, r.stream)] = (seen, exp)
        fresh = [r for name, r in names.items() if not self.state.applied(name)]
        by_stamp: dict[str, list[str]] = defaultdict(list)
        for r in fresh:
            by_stamp[r.stamp].append(f"{topic}|{r.stamp}|{r.stream}|{r.chunk}")
        if not fresh:
            return None, by_stamp, meta_by_stamp
        keep = self.spark.createDataFrame([(r.stamp, r.stream, r.chunk) for r in fresh],
                                          "stamp string, stream string, chunk int")
        return (parsed.join(F.broadcast(keep), ["stamp", "stream", "chunk"])
                .select("stamp", "stream", F.explode("rows").alias("r")).select("stamp", "stream", "r.*")), by_stamp, meta_by_stamp

    def __call__(self, batch: DataFrame, batch_id: int) -> None:
        began = time.time()
        frame = (batch.select(F.col("value").cast("string").alias("value"))
                 .withColumn("kind", F.get_json_object("value", "$.kind")).cache())

        tied_by_stamp: dict[str, list] = defaultdict(list)
        events, ev_chunks, ev_meta = self.chunks(frame, "events", EVENT_KEEP)
        if events is not None:
            prepared = prepare_events(events, self.rules)
            tied = assign_locations(prepared, self.locations, self.rules)
            # Times leave Spark as epoch seconds / UTC strings: collect() would turn a timestamp into
            # a naive datetime in the MACHINE's time zone, ignoring spark.sql.session.timeZone.
            # DATEADDED is the 15-minute batch stamp (checked: 100% of 3.9M slice events).
            for row in tied.select("event_id", "location_id", "loc_variant", "weight", "EventRootCode",
                                   "Actor1Code", "Actor2Code", "SOURCEURL",
                                   F.col("added").cast("long").alias("added_epoch"),
                                   F.date_format("added", "yyyyMMddHHmmss").alias("stamp")).collect():
                tied_by_stamp[row["stamp"]].append(row.asDict())

        mentions_by_stamp: dict[str, list] = defaultdict(list)
        mentions, mn_chunks, mn_meta = self.chunks(frame, "mentions", MENTION_KEEP)
        if mentions is not None:
            mentions = mentions.select("stamp", F.col("GLOBALEVENTID").cast("long").alias("event_id"),
                                       F.col("MentionIdentifier").alias("url")).cache()
            ids = [r.event_id for r in mentions.select("event_id").distinct().collect() if r.event_id is not None]
            known = self.state.registered(ids) | {r["event_id"] for rows in tied_by_stamp.values() for r in rows}
            if known:
                keep = self.spark.createDataFrame([(int(e),) for e in known], "event_id long")
                for row in mentions.join(F.broadcast(keep), "event_id").collect():
                    mentions_by_stamp[row.stamp].append((row.event_id, row.url))
            mentions.unpersist()

        markers = {}
        for r in (frame.where(F.col("kind") == "marker")
                  .select(F.from_json("value", MARKER).alias("m")).select("m.*").collect()):
            # The global volume in the marker covers the producer's streams; scoring it against
            # another stream set would silently change every normalised score.
            produced = list(r.streams) if r.streams is not None else list(STREAMS)
            if produced != self.streams:
                raise RuntimeError(f"batch {r.stamp} was produced from streams {produced}, but this scorer's "
                                   f"config says {self.streams}; start the producer with the same --config")
            markers[r.stamp] = r.global_events
        frame.unpersist()

        self.apply_microbatch(batch_id, tied_by_stamp, mentions_by_stamp, markers,
                              ev_chunks, mn_chunks, ev_meta, mn_meta, began=began)

    def apply_microbatch(self, batch_id: int, tied_by_stamp: dict, mentions_by_stamp: dict,
                         markers: dict, ev_chunks: dict, mn_chunks: dict,
                         ev_meta: dict, mn_meta: dict, began: float | None = None) -> None:
        began = time.time() if began is None else began
        all_stamps = (set(tied_by_stamp) | set(mentions_by_stamp) | set(markers)
                      | set(ev_chunks) | set(mn_chunks) | set(ev_meta) | set(mn_meta))
        for stamp in sorted(all_stamps):
            self.state.check_continuity(stamp)
            local_meta = {**ev_meta.get(stamp, {}), **mn_meta.get(stamp, {})}
            if stamp in markers:
                self.state.verify_complete(stamp, self.streams, local_meta)
                tied_rows, mention_rows = self.state.pop_staged(
                    stamp, tied_by_stamp.get(stamp, []), mentions_by_stamp.get(stamp, []))
                self.state.apply_events(tied_rows)
                self.state.apply_mentions(stamp, mention_rows)
                self.state.score(stamp, int(markers[stamp] or 0))
                self.state.clear_staged(stamp, [r["event_id"] for r in tied_rows])
                self.scored += 1
            else:
                self.state.stage_batch(stamp, tied_by_stamp.get(stamp, []), mentions_by_stamp.get(stamp, []), local_meta)
            # Mark each stamp's chunks applied immediately after staging or scoring succeeds.
            self.state.mark_applied(ev_chunks.get(stamp, []) + mn_chunks.get(stamp, []))
        print(f"micro-batch {batch_id}: {len(markers)} GDELT batches scored "
              f"(total {self.scored}) in {time.time() - began:.1f}s", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", default=str(ROOT / "slice_red_sea" / "config.yaml"))
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--topic-prefix", default=os.environ.get("RISK_TOPIC_PREFIX", DEFAULT_TOPIC_PREFIX))
    parser.add_argument("--redis", default=os.environ.get("RISK_REDIS", "redis://localhost:6379/0"))
    parser.add_argument("--redis-prefix", default=os.environ.get("RISK_REDIS_PREFIX", DEFAULT_REDIS_PREFIX))
    parser.add_argument("--mongo", default=os.environ.get("RISK_MONGO", "mongodb://localhost:27017"),
                        help="default: $RISK_MONGO (e.g. Atlas), else local MongoDB")
    parser.add_argument("--mongo-db", default=os.environ.get("RISK_MONGO_DB", DEFAULT_MONGO_DB))
    parser.add_argument("--checkpoint", default=str(ROOT / "stream" / "checkpoints" / "scorer"))
    parser.add_argument("--history-cache", default=None,
                        help="optional local directory caching loaded scores_day arrays across restarts")
    parser.add_argument("--require-bootstrap", action="store_true",
                        help="require initialized scoring state in Redis")
    parser.add_argument("--max-messages", type=int, default=600, help="Kafka messages per micro-batch")
    parser.add_argument("--once", action="store_true", help="process everything available, then stop")
    parser.add_argument("--trigger-seconds", type=int, default=30, help="micro-batch interval when running")
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    args = parser.parse_args()

    config = load_config(args.config)
    redis_client = redis.Redis.from_url(args.redis, decode_responses=True)
    if args.require_bootstrap and not redis_client.get(args.redis_prefix + "bootstrap_until"):
        parser.error("No bootstrap state for the configured Redis prefix. Initialize it before starting the scorer.")
    ensure_topics(args.bootstrap, args.topic_prefix)   # the scorer may start before the producer
    spark = build_session(args.shuffle_partitions)
    state = LiveState(config, redis_client, MongoClient(args.mongo)[args.mongo_db], prefix=args.redis_prefix,
                      history_cache_dir=args.history_cache)

    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", args.bootstrap)
              .option("subscribe", f"{args.topic_prefix}.batches")   # one partition: total order
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", args.max_messages)
              .option("failOnDataLoss", "false")
              .load())
    writer = stream.writeStream.foreachBatch(Handler(spark, config, state)) \
        .option("checkpointLocation", args.checkpoint)
    writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime=f"{args.trigger_seconds} seconds")
    writer.start().awaitTermination()
    spark.stop()


if __name__ == "__main__":
    main()
