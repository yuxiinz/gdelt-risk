"""Spark batch job: GDELT events + mentions -> per-location risk scores, alerts and evaluation.

Same rules and outputs as slice_red_sea/score.py (the pandas reference), split by cost:

  Spark SQL (scales with data volume)       pandas per series (applyInPandas)
  ---------------------------------------   ----------------------------------
  event filter, CAMEO weights, event age    nightly baseline (median / MAD)
  geo-join to locations (broadcast)         long-run level percentile
  incident chaining (window functions)      alert hysteresis
  mention join, first-seen URL per unit     (common/scoring.py, shared code)
  24 h window expansion + aggregation
  global volume normalisation

Local:
    .venv/bin/python batch/score_spark.py --config slice_red_sea/config.yaml \
        --events slice_red_sea/data/candidates/events --mentions slice_red_sea/data/candidates/mentions \
        --counts slice_red_sea/data/counts/events --disruptions slice_red_sea/data/disruptions.csv \
        --out slice_red_sea/data/spark

Dataproc: see batch/README.md (same arguments with hdfs:// paths, common/ shipped with --py-files).

Outputs under --out:
    relevant_events/rules_version=<v>/          one row per (event, location, variant) with incident id
    score_15min/rules_version=<v>/location_id=/ S, n_events, factor, S_norm, mu, sigma, z, level_pct
    alerts/rules_version=<v>/                   one row per alert
    summary/rules_version=<v>/                  lead times per location x variant x signal (CSV)
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import yaml
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common.config import load_config  # noqa: E402
from common.gdelt import config_streams  # noqa: E402
from common.score_store import BIN_SECONDS, SIGNALS, VARIANTS  # noqa: E402
from common.scoring import add_baseline, evaluate, find_alerts, global_factor, normalise  # noqa: E402


# ---------------------------------------------------------------- session

def build_session(app: str, shuffle_partitions: int | None) -> SparkSession:
    builder = SparkSession.builder
    if "PYSPARK_GATEWAY_PORT" not in os.environ:
        # Started with plain `python`, not spark-submit: run locally, workers use this interpreter.
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        builder = builder.master("local[*]").config("spark.driver.memory", "6g")
    builder = (builder.appName(app)
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.execution.arrow.pyspark.enabled", "true")
               .config("spark.ui.showConsoleProgress", "false"))
    if shuffle_partitions:
        builder = builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    ship_common(spark)
    return spark


def ship_common(spark: SparkSession) -> None:
    """Zip common/ and add it to the job so Python workers can import common.scoring."""
    tmp = Path(tempfile.mkdtemp())
    archive = shutil.make_archive(str(tmp / "common"), "zip", root_dir=ROOT, base_dir="common")
    spark.sparkContext.addPyFile(archive)


# ---------------------------------------------------------------- events -> locations

def load_events(spark: SparkSession, path: str, rules: dict) -> DataFrame:
    return prepare_events(spark.read.parquet(path), rules)


def prepare_events(raw: DataFrame, rules: dict) -> DataFrame:
    """Typed columns, CAMEO weight and event-age filter. Used on the archive (batch) and on
    each micro-batch of the Kafka stream (stream/scorer.py)."""
    root_map = F.create_map(*[F.lit(x) for kv in rules["root_weights"].items() for x in (str(kv[0]), float(kv[1]))])
    code_map = F.create_map(*[F.lit(x) for kv in rules["event_code_overrides"].items() for x in (str(kv[0]), float(kv[1]))])
    events = (raw
              .withColumn("event_id", F.col("GLOBALEVENTID").cast("long"))
              .withColumn("lat", F.col("ActionGeo_Lat").cast("double"))
              .withColumn("lon", F.col("ActionGeo_Long").cast("double"))
              .withColumn("geo_type", F.col("ActionGeo_Type").cast("double"))
              .withColumn("added", F.to_timestamp("DATEADDED", "yyyyMMddHHmmss"))
              .withColumn("weight", F.coalesce(code_map[F.col("EventCode")], root_map[F.col("EventRootCode")]))
              .withColumn("age_days", F.datediff(F.to_date("added"), F.to_date("SQLDATE", "yyyyMMdd"))))
    keep = F.col("age_days").isNull() | (F.col("age_days") <= rules["max_event_age_days"])
    return events.where(keep).dropDuplicates(["event_id"])


def locations_frame(spark: SparkSession, config: dict) -> DataFrame:
    rows = [(loc["id"], float(loc["lat"]), float(loc["lon"]), float(loc["radius_km"]),
             *map(float, loc["region_bbox"]["lat"]), *map(float, loc["region_bbox"]["lon"]),
             [str(f) for f in loc.get("feature_ids", [])], list(loc.get("country_fallback", [])))
            for loc in config["locations"]]
    schema = ("loc_id string, loc_lat double, loc_lon double, radius_km double, box_lat0 double, box_lat1 double, "
              "box_lon0 double, box_lon1 double, feature_ids array<string>, country_fallback array<string>")
    return spark.createDataFrame(rows, schema)


def haversine_col(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = (F.radians(c) for c in (lat1, lon1, lat2, lon2))
    a = F.sin((lat2 - lat1) / 2) ** 2 + F.cos(lat1) * F.cos(lat2) * F.sin((lon2 - lon1) / 2) ** 2
    return F.lit(6371.0 * 2) * F.asin(F.sqrt(a))


def assign_locations(events: DataFrame, locations: DataFrame, rules: dict) -> DataFrame:
    """One row per (event, location, location variant), relevant CAMEO categories only."""
    relevant = events.where(F.col("weight").isNotNull())
    joined = relevant.crossJoin(F.broadcast(locations))
    city = F.col("geo_type").isin(*[float(t) for t in rules["city_geo_types"]])
    in_circle = city & (haversine_col("lat", "lon", "loc_lat", "loc_lon") <= F.col("radius_km"))
    in_box = (city & F.col("lat").between(F.col("box_lat0"), F.col("box_lat1"))
              & F.col("lon").between(F.col("box_lon0"), F.col("box_lon1")))
    named = F.array_contains("feature_ids", F.col("ActionGeo_FeatureID"))
    country = (F.col("geo_type") == 1.0) & F.array_contains("country_fallback", F.col("ActionGeo_CountryCode"))
    variants = F.array(*[F.struct(F.lit(name).alias("name"), cond.alias("ok")) for name, cond in (
        ("circle", in_circle), ("gazetteer", in_circle | named), ("region", in_box), ("region+country", in_box | country))])
    return (joined.withColumn("variant", F.explode(F.filter(variants, lambda v: v["ok"])))
            .select(F.col("loc_id").alias("location_id"), F.col("variant.name").alias("loc_variant"),
                    "event_id", "added", "weight", "EventRootCode", "EventCode", "Actor1Code", "Actor2Code",
                    "ActionGeo_FullName", "ActionGeo_FeatureID", "lat", "lon", "SOURCEURL"))


def assign_incidents(tied: DataFrame, rules: dict) -> DataFrame:
    """Chain events with the same incident key when consecutive events are <= gap apart."""
    key = F.concat_ws("|", "location_id", "loc_variant", "EventRootCode")
    if "actors" in rules["incident_key"]:
        pair = F.concat_ws("~", F.array_sort(F.array(F.coalesce("Actor1Code", F.lit("")),
                                                    F.coalesce("Actor2Code", F.lit("")))))
        key = F.concat_ws("|", key, pair)
    order = Window.partitionBy("incident_key").orderBy("added", "event_id")
    gap = F.col("added").cast("long") - F.lag("added").over(order).cast("long")
    new = (F.lag("added").over(order).isNull() | (gap > rules["incident_gap_hours"] * 3600)).cast("int")
    running = Window.partitionBy("incident_key").orderBy("added", "event_id").rowsBetween(Window.unboundedPreceding, 0)
    return (tied.withColumn("incident_key", key)
            .withColumn("_new", new)
            .withColumn("_seq", F.sum("_new").over(running))
            .withColumn("incident", F.concat_ws("#", "incident_key", F.col("_seq").cast("string")))
            .drop("_new", "_seq")
            # rules v2: incident weight is fixed by its first event
            .withColumn("incident_weight", F.first("weight").over(
                Window.partitionBy("incident").orderBy("added", "event_id")
                .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing))))


# ---------------------------------------------------------------- signals

def expand_window(frame: DataFrame, window: int, n_bins: int) -> DataFrame:
    """Each row at bin b counts toward every window ending in [b, b + window - 1]."""
    return frame.withColumn("wbin", F.explode(F.sequence(F.col("bin"), F.least(F.col("bin") + window - 1,
                                                                              F.lit(n_bins - 1)))))


def new_sightings(m: DataFrame, unit: list[str], horizon_bins: int) -> DataFrame:
    """(unit, url) sightings that count as new: never seen, or last seen > horizon_bins ago."""
    keys = ["location_id", "loc_variant", *unit, "url"]
    seen = m.select(*keys, "bin").distinct()
    previous = F.lag("bin").over(Window.partitionBy(*keys).orderBy("bin"))
    return (seen.withColumn("_prev", previous)
            .where(F.col("_prev").isNull() | (F.col("bin") - F.col("_prev") > horizon_bins)).drop("_prev"))


def build_signals(mentions: DataFrame, tied: DataFrame, start: datetime, n_bins: int, window: int,
                  rules: dict, location_ids: list[str] | None = None) -> DataFrame:
    keys = ["location_id", "loc_variant"]
    start_epoch = int((start - datetime(1970, 1, 1)).total_seconds())
    horizon = rules["url_dedupe_days"] * 96
    age = F.col("available").cast("long") - F.col("added").cast("long")
    m = (mentions.join(tied.select("event_id", *keys, "incident", "weight", "incident_weight", "added"), "event_id")
         # rules v2: the event must already be known, and not older than event_registry_days
         .where((age >= 0) & (age <= rules["event_registry_days"] * 86400))
         .withColumn("bin", F.floor((F.col("available").cast("long") - start_epoch) / BIN_SECONDS))
         .where((F.col("bin") >= 0) & (F.col("bin") < n_bins))).cache()

    parts = []
    for signal, unit, weight_col in (("incident", "incident", "incident_weight"), ("event", "event_id", "weight")):
        first = new_sightings(m, [unit], horizon)
        pairs = first.groupBy(*keys, unit, "bin").agg(F.count("*").alias("n"))
        per_window = (expand_window(pairs, window, n_bins)
                      .groupBy(*keys, unit, "wbin").agg(F.sum("n").alias("n")))
        weights = m.groupBy(*keys, unit).agg(F.max(weight_col).alias("w"))   # constant per unit
        s = (per_window.join(weights, [*keys, unit])
             .groupBy(*keys, "wbin").agg(F.sum(F.col("w") * F.log1p("n")).alias("S")))
        parts.append(s.withColumn("signal", F.lit(signal)))
    first_url = new_sightings(m, [], horizon)
    count = (expand_window(first_url.groupBy(*keys, "bin").agg(F.count("*").alias("n")), window, n_bins)
             .groupBy(*keys, "wbin").agg(F.sum("n").cast("double").alias("S")))
    parts.append(count.withColumn("signal", F.lit("count")))
    signals = parts[0].unionByName(parts[1]).unionByName(parts[2])

    n_events = (expand_window(m.select(*keys, "event_id", "bin").distinct(), window, n_bins)
                .select(*keys, "event_id", "wbin").distinct()
                .groupBy(*keys, "wbin").agg(F.count("*").alias("n_events")))

    spark = mentions.sparkSession
    locs = (spark.createDataFrame([(lid,) for lid in location_ids], "location_id string")
            if location_ids else m.select("location_id").distinct())
    dense = (locs.crossJoin(spark.createDataFrame([(v,) for v in VARIANTS], "loc_variant string"))
             .crossJoin(spark.createDataFrame([(s,) for s in SIGNALS], "signal string"))
             .crossJoin(spark.range(n_bins).withColumnRenamed("id", "wbin")))
    return (dense.join(signals, [*keys, "signal", "wbin"], "left")
            .join(n_events, [*keys, "wbin"], "left")
            .fillna({"S": 0.0, "n_events": 0})
            .withColumnRenamed("wbin", "bin"))


def global_factor_frame(spark: SparkSession, counts_path: str, start: datetime, n_bins: int, window: int,
                        rules: dict, streams: list[str]) -> DataFrame:
    """Global events per 15-minute bin are aggregated in Spark (one row per GDELT batch file);
    the resulting n_bins-long series goes through the shared causal normalisation."""
    start_epoch = int((start - datetime(1970, 1, 1)).total_seconds())
    counts = (spark.read.parquet(counts_path).where((F.col("rows") > 0) & F.col("stream").isin(*streams))
              .withColumn("bin", F.floor((F.to_timestamp("batch", "yyyyMMddHHmmss").cast("long") - start_epoch)
                                         / BIN_SECONDS))
              .groupBy("bin").agg(F.sum("rows").alias("rows"))).toPandas()
    rows = counts.set_index("bin")["rows"].reindex(range(n_bins), fill_value=0).to_numpy()
    times = (pd.Timestamp(start) + pd.to_timedelta(range(n_bins), unit="m") * 15).to_numpy()
    factor = global_factor(rows, times, window, rules)
    return spark.createDataFrame(pd.DataFrame({"bin": range(n_bins), "factor": factor}))


# ---------------------------------------------------------------- per-series steps (pandas, shared code)

SCORE_SCHEMA = T.StructType([
    T.StructField("location_id", T.StringType()), T.StructField("loc_variant", T.StringType()),
    T.StructField("signal", T.StringType()), T.StructField("time", T.TimestampType()),
    T.StructField("bin", T.LongType()), T.StructField("S", T.DoubleType()),
    T.StructField("n_events", T.LongType()), T.StructField("factor", T.DoubleType()),
    T.StructField("S_norm", T.DoubleType()), T.StructField("mu", T.DoubleType()),
    T.StructField("sigma", T.DoubleType()), T.StructField("z", T.DoubleType()),
    T.StructField("level_pct", T.DoubleType()),
])
ALERT_SCHEMA = T.StructType([
    T.StructField("location_id", T.StringType()), T.StructField("loc_variant", T.StringType()),
    T.StructField("signal", T.StringType()), T.StructField("time", T.TimestampType()),
    T.StructField("z", T.DoubleType()), T.StructField("S", T.DoubleType()),
    T.StructField("n_events", T.LongType()), T.StructField("level_pct", T.DoubleType()),
])


def score_series(rules: dict):
    def run(frame: pd.DataFrame) -> pd.DataFrame:
        frame = frame.sort_values("time").reset_index(drop=True)
        frame["S"], frame["S_norm"] = normalise(frame["S"].to_numpy(), frame["factor"].to_numpy())
        return add_baseline(frame, rules)[[f.name for f in SCORE_SCHEMA.fields]]
    return run


def alert_series(rules: dict):
    def run(frame: pd.DataFrame) -> pd.DataFrame:
        frame = frame.sort_values("time").reset_index(drop=True)
        alerts = find_alerts(frame, rules)
        for key in ("location_id", "loc_variant", "signal"):
            alerts.insert(0, key, frame[key].iloc[0])
        return alerts[[f.name for f in ALERT_SCHEMA.fields]]
    return run


# ---------------------------------------------------------------- main

def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", required=True)
    parser.add_argument("--events", required=True)
    parser.add_argument("--mentions", required=True)
    parser.add_argument("--counts", required=True)
    parser.add_argument("--disruptions", help="CSV of PortWatch disruption episodes covering the period; without it the summary (lead times) is skipped")
    parser.add_argument("--out", required=True)
    parser.add_argument("--shuffle-partitions", type=int, default=None)
    args = parser.parse_args()

    # The config is read on the driver, so it must be a local file (on Dataproc: --files config.yaml).
    config = load_config(args.config)
    rules, period = config["rules"], config["period"]
    version = rules["version"]
    start = datetime.fromisoformat(period["start"])
    n_bins = int(((datetime.fromisoformat(period["end"]) + timedelta(days=1)) - start).total_seconds() // BIN_SECONDS)
    window = rules["window_hours"] * 3600 // BIN_SECONDS

    spark = build_session("gdelt-risk-score", args.shuffle_partitions)
    out = args.out.rstrip("/")

    # Only batches inside the period are inputs, like a live system started at period start.
    lo = period["start"].replace("-", "") + "000000"
    hi = (datetime.fromisoformat(period["end"]) + timedelta(days=1)).strftime("%Y%m%d%H%M%S")
    streams = config_streams(config)
    in_period = (F.col("batch") >= lo) & (F.col("batch") < hi) & F.col("stream").isin(*streams)
    events = prepare_events(spark.read.parquet(args.events).where(in_period), rules)
    tied = assign_incidents(assign_locations(events, locations_frame(spark, config), rules), rules).cache()
    # few output files: the NYU HDFS quota counts files (300k), not only bytes
    tied.coalesce(4).write.mode("overwrite").parquet(f"{out}/relevant_events/rules_version={version}")

    mentions = (spark.read.parquet(args.mentions).where(in_period)
                .select(F.col("GLOBALEVENTID").cast("long").alias("event_id"),
                        F.col("MentionIdentifier").alias("url"),
                        F.to_timestamp("batch", "yyyyMMddHHmmss").alias("available")))
    signals = build_signals(mentions, tied, start, n_bins, window, rules,
                            [loc["id"] for loc in config["locations"]])
    factor = global_factor_frame(spark, args.counts, start, n_bins, window, rules, streams)
    start_epoch = int((start - datetime(1970, 1, 1)).total_seconds())
    series = (signals.join(F.broadcast(factor), "bin")
              .withColumn("S_norm", F.lit(None).cast("double"))   # set per series by normalise()
              .withColumn("time", F.timestamp_seconds(F.col("bin") * BIN_SECONDS + start_epoch))
              .withColumn("mu", F.lit(None).cast("double")).withColumn("sigma", F.lit(None).cast("double"))
              .withColumn("z", F.lit(None).cast("double")).withColumn("level_pct", F.lit(None).cast("double"))
              .select(*[f.name for f in SCORE_SCHEMA.fields]))

    keys = ["location_id", "loc_variant", "signal"]
    scores = series.groupBy(*keys).applyInPandas(score_series(rules), SCORE_SCHEMA)
    scores.repartition("location_id").write.mode("overwrite").partitionBy("location_id") \
        .parquet(f"{out}/score_15min/rules_version={version}")
    scores = spark.read.parquet(f"{out}/score_15min/rules_version={version}")

    alerts = scores.groupBy(*keys).applyInPandas(alert_series(rules), ALERT_SCHEMA)
    alerts.coalesce(1).write.mode("overwrite").parquet(f"{out}/alerts/rules_version={version}")

    if not args.disruptions:
        print("no --disruptions for this period: summary (lead times) skipped")
    else:
        # Evaluation is tiny (alerts x disruptions): do it on the driver with the shared code.
        alert_pdf = spark.read.parquet(f"{out}/alerts/rules_version={version}").toPandas()
        disruptions = pd.read_csv(args.disruptions, parse_dates=["start", "end"])
        series_keys = scores.select(*keys).distinct().toPandas().sort_values(keys)
        summary = []
        for row in series_keys.itertuples(index=False):
            mine = alert_pdf[(alert_pdf["location_id"] == row.location_id) & (alert_pdf["loc_variant"] == row.loc_variant)
                             & (alert_pdf["signal"] == row.signal)].sort_values("time")
            dis = disruptions[disruptions["location_id"] == row.location_id].sort_values("start")
            summary.append({"location_id": row.location_id, "loc_variant": row.loc_variant, "signal": row.signal,
                            **evaluate(mine, dis, config["disruption"], config.get("quiet_until"))})
        summary = pd.DataFrame(summary)
        spark.createDataFrame(summary.astype(str)).coalesce(1).write.mode("overwrite").option("header", True) \
            .csv(f"{out}/summary/rules_version={version}")
        with pd.option_context("display.width", 220, "display.max_columns", 20):
            print(summary)
    spark.stop()


if __name__ == "__main__":
    main()
