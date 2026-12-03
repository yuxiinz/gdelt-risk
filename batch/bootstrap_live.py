"""Warm start: turn batch output into the live scorer's state, as of the end of the batch period.

Without this the live path starts cold and has no baseline for 28 days. With it,
`stream/scorer.py` continues from the next 15-minute batch as if it had been running
since period.start. tests/test_warm_start.py checks that batch + bootstrap + live
gives exactly the results of one batch run over the whole period.

What is written (T = end of period, H = url_dedupe_days, R = event_registry_days):

  Redis (same keys as stream/state.py)
    ev:{event_id}       registry of tied events added in the last R days
    inc:{key}           chaining state from the last event of EVERY incident key (so new
                        incident numbers never collide with old ones)
    incurl:{incident}   up to 5 most recent source URLs per registered incident
    seen:...            last sighting bin of each (unit, URL) seen in the last H days
    win:...:{bin}, w:   new-sighting counts and unit weights for the last 24 h
    evbin:...:{bin}     events with a mention in each of the last 96 bins
    global, global_rolling   global events per bin for the whole period
    armed               alert hysteresis state at T
    bootstrap_until     last batch stamp covered; the scorer skips anything up to it
  MongoDB
    scores, alerts      full history from the batch output

    .venv/bin/python batch/bootstrap_live.py --config slice_red_sea/config.yaml \\
        --batch-out slice_red_sea/data/spark --mentions slice_red_sea/data/candidates/mentions \\
        --counts slice_red_sea/data/counts/events
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import yaml
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from batch.score_spark import BIN_SECONDS, build_session, new_sightings  # noqa: E402
from common.gdelt import config_streams  # noqa: E402
from common.scoring import alert_step  # noqa: E402

WINDOW_BINS = 96
GC_SECONDS = 40 * 86400


def epoch(t: datetime) -> int:
    return int((t - datetime(1970, 1, 1)).total_seconds())


def write_redis(frame, redis_url: str, prefix: str, kind: str) -> None:
    """Write rows to Redis from the executors (one pipeline per partition)."""
    def run(rows):
        import redis
        r = redis.Redis.from_url(redis_url)
        pipe = r.pipeline(transaction=False)
        n = 0
        for row in rows:
            if kind == "set":
                pipe.set(prefix + row["key"], row["value"], ex=GC_SECONDS)
            elif kind == "hset":
                pipe.hset(prefix + row["key"], row["field"], row["value"])
                pipe.expire(prefix + row["key"], GC_SECONDS)
            elif kind == "sadd":
                pipe.sadd(prefix + row["key"], *row["members"])
                pipe.expire(prefix + row["key"], GC_SECONDS)
            elif kind == "rpush":
                pipe.delete(prefix + row["key"])
                pipe.rpush(prefix + row["key"], *row["members"])
                pipe.expire(prefix + row["key"], GC_SECONDS)
            n += 1
            if n % 5000 == 0:
                pipe.execute()
        pipe.execute()
    frame.foreachPartition(run)


def write_mongo(frame, mongo_url: str, db_name: str, collection: str) -> None:
    """Insert rows into MongoDB from the executors. `time_epoch` becomes a UTC datetime."""
    def run(rows):
        from pymongo import MongoClient
        coll = MongoClient(mongo_url)[db_name][collection]
        batch = []
        for row in rows:
            doc = row.asDict()
            doc["time"] = datetime(1970, 1, 1) + timedelta(seconds=doc.pop("time_epoch"))
            batch.append(doc)
            if len(batch) == 5000:
                coll.insert_many(batch, ordered=False)
                batch = []
        if batch:
            coll.insert_many(batch, ordered=False)
    frame.foreachPartition(run)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", required=True)
    parser.add_argument("--batch-out", required=True, help="--out of batch/score_spark.py")
    parser.add_argument("--mentions", required=True)
    parser.add_argument("--counts", required=True)
    parser.add_argument("--redis", default="redis://localhost:6379/0")
    parser.add_argument("--redis-prefix", default="risk:")
    parser.add_argument("--mongo", default="mongodb://localhost:27017")
    parser.add_argument("--mongo-db", default="gdelt_risk")
    args = parser.parse_args()

    config = yaml.safe_load(Path(args.config).read_text(encoding="utf-8"))
    rules, period, version = config["rules"], config["period"], config["rules"]["version"]
    streams = config_streams(config)
    origin = datetime.fromisoformat(period["start"])
    end = datetime.fromisoformat(period["end"]) + timedelta(days=1)          # exclusive
    last_bin = int((end - origin).total_seconds() // BIN_SECONDS) - 1
    horizon, registry_s = rules["url_dedupe_days"] * 96, rules["event_registry_days"] * 86400
    p = args.redis_prefix
    spark = build_session("gdelt-risk-bootstrap", 8)
    out = args.batch_out.rstrip("/")

    tied = (spark.read.parquet(f"{out}/relevant_events/rules_version={version}")
            .withColumn("added_epoch", F.col("added").cast("long")).cache())

    # 1. registry: events that future mentions may still reference
    entry = F.struct(F.col("location_id").alias("loc"), F.col("loc_variant").alias("var"),
                     F.col("incident").alias("incident"), F.col("incident_weight").alias("iw"),
                     F.col("weight").alias("w"), F.col("added_epoch").alias("added"))
    registry = (tied.where(F.col("added_epoch") >= epoch(end) - registry_s)
                .groupBy("event_id").agg(F.to_json(F.collect_list(entry)).alias("value"))
                .select(F.concat(F.lit("ev:"), F.col("event_id").cast("string")).alias("key"), "value"))
    write_redis(registry, args.redis, p, "set")

    # 2. incident chaining state from the last event of every key; recent source URLs
    latest = Window.partitionBy("incident_key").orderBy(F.desc("added_epoch"), F.desc("event_id"))
    last = tied.withColumn("_rn", F.row_number().over(latest)).where(F.col("_rn") == 1)
    chain = last.select(F.concat(F.lit("inc:"), "incident_key").alias("key"),
                        F.explode(F.create_map(
                            F.lit("last"), F.col("added_epoch").cast("string"),
                            F.lit("seq"), F.element_at(F.split("incident", "#"), -1),
                            F.lit("weight"), F.col("incident_weight").cast("string"))).alias("field", "value"))
    write_redis(chain, args.redis, p, "hset")
    recent_url = Window.partitionBy("incident").orderBy(F.desc("added_epoch"), F.desc("event_id"))
    urls = (tied.where(F.col("added_epoch") >= epoch(end) - registry_s)
            .withColumn("_rn", F.row_number().over(recent_url)).where(F.col("_rn") <= 5)
            .groupBy("incident").agg(F.sort_array(F.collect_list(F.struct("_rn", F.coalesce("SOURCEURL", F.lit(""))
                                                                          .alias("u")))).alias("l"))
            .select(F.concat(F.lit("incurl:"), "incident").alias("key"), F.col("l.u").alias("members")))
    write_redis(urls, args.redis, p, "rpush")

    # 3. sightings over the last H days + 24 h, with the same filters as the batch job
    lo = (end - timedelta(minutes=15 * (horizon + WINDOW_BINS)) - timedelta(days=1)).strftime("%Y%m%d%H%M%S")
    hi = end.strftime("%Y%m%d%H%M%S")
    age = F.col("available") - F.col("added_epoch")
    m = (spark.read.parquet(args.mentions).where((F.col("batch") >= lo) & (F.col("batch") < hi)
                                                 & F.col("stream").isin(*streams)
                                                 & (F.col("batch") >= origin.strftime("%Y%m%d%H%M%S")))
         .select(F.col("GLOBALEVENTID").cast("long").alias("event_id"), F.col("MentionIdentifier").alias("url"),
                 F.to_timestamp("batch", "yyyyMMddHHmmss").cast("long").alias("available"))
         .join(tied.select("event_id", "location_id", "loc_variant", "incident", "weight", "incident_weight",
                           "added_epoch"), "event_id")
         .where((age >= 0) & (age <= registry_s))
         .withColumn("bin", F.floor((F.col("available") - epoch(origin)) / BIN_SECONDS))
         .withColumn("_", F.lit("_")).cache())
    for signal, unit, weight_col in (("incident", "incident", "incident_weight"), ("event", "event_id", "weight"),
                                     ("count", "_", None)):
        series = F.concat_ws("|", "location_id", "loc_variant", F.lit(signal))
        unit_str = F.col(unit).cast("string")
        seen = (m.groupBy("location_id", "loc_variant", unit, "url").agg(F.max("bin").alias("last"))
                .where(F.col("last") > last_bin - horizon)
                .select(F.concat_ws(":", F.lit("seen"), series, unit_str, "url").alias("key"),
                        F.col("last").cast("string").alias("value")))
        write_redis(seen, args.redis, p, "set")
        fresh = new_sightings(m, [unit], horizon).where(F.col("bin") > last_bin - WINDOW_BINS)
        win = (fresh.groupBy("location_id", "loc_variant", unit, "bin").agg(F.count("*").alias("n"))
               .select(F.concat_ws(":", F.lit("win"), series, F.col("bin").cast("string")).alias("key"),
                       unit_str.alias("field"), F.col("n").cast("string").alias("value")))
        write_redis(win, args.redis, p, "hset")
        weight = F.col(weight_col) if weight_col else F.lit(1.0)
        weights = (m.groupBy("location_id", "loc_variant", unit).agg(F.max(weight).alias("w"))
                   .select(F.concat_ws(":", F.lit("w"), series).alias("key"), unit_str.alias("field"),
                           F.col("w").cast("string").alias("value")))
        write_redis(weights, args.redis, p, "hset")
    evbin = (m.where(F.col("bin") > last_bin - WINDOW_BINS)
             .groupBy("location_id", "loc_variant", "bin").agg(F.collect_set(F.col("event_id").cast("string"))
                                                                .alias("members"))
             .select(F.concat_ws(":", F.lit("evbin"), F.concat_ws("|", "location_id", "loc_variant"),
                                 F.col("bin").cast("string")).alias("key"), "members"))
    write_redis(evbin, args.redis, p, "sadd")

    # 4. global volume per bin (whole period) and its trailing 24 h sum, as the live scorer keeps them
    counts = (spark.read.parquet(args.counts).where((F.col("rows") > 0) & (F.col("batch") < hi)
                                                    & F.col("stream").isin(*streams)
                                                    & (F.col("batch") >= origin.strftime("%Y%m%d%H%M%S")))
              .groupBy("batch").agg(F.sum("rows").alias("rows")).toPandas())
    counts["bin"] = ((pd.to_datetime(counts["batch"], format="%Y%m%d%H%M%S") - origin) // pd.Timedelta(minutes=15))
    rows = counts.set_index("bin")["rows"].reindex(range(last_bin + 1), fill_value=0).to_numpy()
    rolling = pd.Series(rows, dtype=float).rolling(WINDOW_BINS, min_periods=1).sum().to_numpy()
    import redis
    r = redis.Redis.from_url(args.redis)
    r.hset(p + "global", mapping={b: int(v) for b, v in enumerate(rows)})
    r.hset(p + "global_rolling", mapping={b: float(v) for b, v in enumerate(rolling)})

    # 5. score history and alerts into MongoDB; hysteresis state at T
    scores = (spark.read.parquet(f"{out}/score_15min/rules_version={version}")
              .withColumn("time_epoch", F.col("time").cast("long")).drop("time"))
    write_mongo(scores, args.mongo, args.mongo_db, "scores")
    alerts = (spark.read.parquet(f"{out}/alerts/rules_version={version}")
              .withColumn("time_epoch", F.col("time").cast("long")).drop("time")
              .withColumn("rules_version", F.lit(version)).withColumn("source", F.lit("batch")))
    write_mongo(alerts, args.mongo, args.mongo_db, "alerts")

    def final_armed(frame: pd.DataFrame) -> pd.DataFrame:
        armed = True
        for z, n in frame.sort_values("time_epoch")[["z", "n_events"]].itertuples(index=False):
            _, armed = alert_step(armed, z, n, rules)
        return pd.DataFrame({"series": [f"{frame.location_id.iloc[0]}|{frame.loc_variant.iloc[0]}|"
                                        f"{frame.signal.iloc[0]}"], "armed": ["1" if armed else "0"]})
    armed = (scores.select("location_id", "loc_variant", "signal", "time_epoch", "z", "n_events")
             .groupBy("location_id", "loc_variant", "signal")
             .applyInPandas(final_armed, T.StructType([T.StructField("series", T.StringType()),
                                                       T.StructField("armed", T.StringType())])).toPandas())
    if len(armed):
        r.hset(p + "armed", mapping=dict(zip(armed["series"], armed["armed"])))
    # current state of the primary series, so the dashboard ranking is filled before the first live batch
    primary = config.get("primary", {"loc_variant": "gazetteer", "signal": "incident"})
    latest = (scores.where((F.col("loc_variant") == primary["loc_variant"]) & (F.col("signal") == primary["signal"])
                           & (F.col("time_epoch") == F.lit(epoch(end) - BIN_SECONDS)))
              .select("location_id", "time_epoch", "z", "level_pct", "S", "n_events").collect())
    for row in latest:
        z = 0.0 if row["z"] is None or np.isnan(row["z"]) else row["z"]
        level = 0.0 if row["level_pct"] is None or np.isnan(row["level_pct"]) else row["level_pct"]
        r.zadd(p + "rank:z", {row["location_id"]: z})
        r.zadd(p + "rank:level", {row["location_id"]: level})
        t = (datetime(1970, 1, 1) + timedelta(seconds=row["time_epoch"])).isoformat()
        # A series without a baseline yet has z / level None; store NaN like stream/state.py does
        # (Redis rejects None, and the API reads "nan" back as null).
        nan = float("nan")
        r.hset(p + f"current:{row['location_id']}", mapping={
            "time": t, "z": nan if row["z"] is None else row["z"],
            "level_pct": nan if row["level_pct"] is None else row["level_pct"],
            "S": nan if row["S"] is None else row["S"], "n_events": row["n_events"] or 0})
    until = (end - timedelta(minutes=15)).strftime("%Y%m%d%H%M%S")
    r.set(p + "bootstrap_until", until)
    print(f"bootstrapped live state up to {until}: registry {registry.count()} events, "
          f"{len(armed)} series, scores {scores.count()} rows", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
