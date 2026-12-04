"""Benchmark subtask in Spark (DataFrame API): filter, location match, daily counts. See subtask.py.

    dataproc/submit.sh benchmark/subtask_spark.py --config C --events hdfs://.../canonical/gdelt_events \\
        --size 10 --out hdfs://.../bench/spark_10
    SPARK_MASTER='local[16]' dataproc/submit.sh benchmark/subtask_spark.py ...      # one machine

Prints one line: engine, rows, seconds (from the first read to the written output, without the
Spark session start-up, which run_benchmark.sh measures separately as wall-clock time).
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from batch.score_spark import build_session  # noqa: E402
from benchmark.subtask import COLUMNS, SIZES, spec_from_config  # noqa: E402
from common.config import load_config  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", required=True)
    parser.add_argument("--events", required=True)
    parser.add_argument("--size", choices=list(SIZES))
    parser.add_argument("--start", help="instead of --size: first day (YYYY-MM-DD)")
    parser.add_argument("--end", help="instead of --size: last day (YYYY-MM-DD)")
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    start, end = SIZES[args.size] if args.size else (args.start, args.end)
    lo, hi = start.replace("-", "") + "000000", end.replace("-", "") + "234500"
    spec = spec_from_config(load_config(args.config))

    spark = build_session("gdelt-risk-bench-subtask", None)
    began = time.time()
    root_map = F.create_map(*[F.lit(x) for k, v in spec["root_weights"].items() for x in (k, v)])
    code_map = F.create_map(*[F.lit(x) for k, v in spec["code_overrides"].items() for x in (k, v)])
    events = (spark.read.parquet(args.events).where((F.col("batch") >= lo) & (F.col("batch") <= hi))
              .select(*COLUMNS)
              .withColumn("w", F.coalesce(code_map[F.col("EventCode")], root_map[F.col("EventRootCode")]))
              .where(F.col("w").isNotNull())
              .withColumn("age", F.datediff(F.to_date(F.substring("DATEADDED", 1, 8), "yyyyMMdd"),
                                            F.to_date("SQLDATE", "yyyyMMdd")))
              .where(F.col("age").isNull() | (F.col("age") <= spec["max_age_days"]))
              .withColumn("city", F.col("ActionGeo_Type").isin(*spec["city_geo_types"]))
              .withColumn("lat", F.col("ActionGeo_Lat").cast("double"))
              .withColumn("lon", F.col("ActionGeo_Long").cast("double")))
    locations = spark.createDataFrame(
        [(loc["id"], loc["lat"], loc["lon"], loc["radius_km"], loc["feature_ids"]) for loc in spec["locations"]],
        "location_id string, loc_lat double, loc_lon double, radius_km double, feature_ids array<string>")
    rad = F.radians
    a = (F.sin((rad("loc_lat") - rad("lat")) / 2) ** 2
         + F.cos(rad("lat")) * F.cos(rad("loc_lat")) * F.sin((rad("loc_lon") - rad("lon")) / 2) ** 2)
    distance = F.lit(6371.0 * 2) * F.asin(F.sqrt(a))
    matched = (events.crossJoin(F.broadcast(locations))
               .where((F.col("city") & (distance <= F.col("radius_km")))
                      | F.array_contains("feature_ids", F.coalesce(F.col("ActionGeo_FeatureID"), F.lit("")))))
    daily = (matched.groupBy("location_id", F.substring("DATEADDED", 1, 8).alias("day"))
             .agg(F.count("*").alias("n_events"), F.round(F.sum("w"), 6).alias("weight_sum")))
    daily.coalesce(1).write.mode("overwrite").option("header", True).csv(args.out)
    rows = spark.read.option("header", True).csv(args.out).count()
    print(f"RESULT engine=spark rows={rows} seconds={time.time() - began:.1f}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
