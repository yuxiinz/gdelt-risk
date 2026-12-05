"""Discover GDELT ActionGeo_FeatureID candidates and city-level noise around each location.

Reads the canonical GDELT events Parquet (HDFS or local) and prints, for each configured
location:
  1. Top FeatureIDs inside `region_bbox` or matching the location name / keywords (for
     populating `feature_ids` in common/locations.yaml).
  2. Top place names inside `radius_km` (for spotting unrelated city-center noise such as
     Istanbul in `bosporus` or Panama City in `panama`).

    dataproc/submit.sh tools/find_feature_ids.py --config live/config_live.yaml \\
        --events hdfs:///user/$USER/gdelt-risk/canonical/gdelt_events \\
        --start 2024-01-01 --end 2024-12-31 > dataproc/feature_ids.txt
"""

from __future__ import annotations

import argparse
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from batch.score_spark import build_session, haversine_col, prepare_events  # noqa: E402
from common.config import load_config  # noqa: E402
from common.gdelt import config_streams  # noqa: E402


def name_pattern(loc: dict) -> str:
    """Case-insensitive regex of whole words from the location name (dropping generic and short words,
    so "el" does not match "Israel" nor "Dover" "Andover")."""
    stop = {"port", "of", "strait", "canal", "the", "and"}
    tokens = [t for t in re.split(r"[^A-Za-z0-9]+", loc["name"]) if len(t) >= 3 and t.lower() not in stop]
    return r"\b(" + "|".join(re.escape(t) for t in (tokens or [loc["name"]])) + r")\b"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", default=str(ROOT / "live" / "config_live.yaml"))
    parser.add_argument("--events", required=True)
    parser.add_argument("--start", default="2022-01-01")
    parser.add_argument("--end", default=str(datetime.now(timezone.utc).date()))
    parser.add_argument("--top", type=int, default=15)
    parser.add_argument("--pattern", help="also list, anywhere in the world, the FeatureIDs whose place name matches "
                        "this case-insensitive regex (e.g. 'hormuz|persian gulf|english channel'), with the "
                        "distance to the nearest location: named features the per-location lists miss")
    args = parser.parse_args()

    config = load_config(args.config)
    rules, streams = config["rules"], config_streams(config)
    lo = args.start.replace("-", "") + "000000"
    hi = args.end.replace("-", "") + "235959"

    spark = build_session("gdelt-risk-feature-ids", None)
    raw = spark.read.parquet(args.events).where((F.col("batch") >= lo) & (F.col("batch") <= hi)
                                                & F.col("stream").isin(*streams))
    events = prepare_events(raw, rules).where(F.col("weight").isNotNull()).cache()

    for loc in config["locations"]:
        lat0, lat1 = loc["region_bbox"]["lat"]
        lon0, lon1 = loc["region_bbox"]["lon"]
        pat = name_pattern(loc)
        in_box = F.col("lat").between(lat0, lat1) & F.col("lon").between(lon0, lon1)
        by_name = F.lower(F.coalesce("ActionGeo_FullName", F.lit(""))).rlike(pat.lower())
        in_circle = (F.col("geo_type").isin(*[float(t) for t in rules["city_geo_types"]])
                     & (haversine_col("lat", "lon", F.lit(float(loc["lat"])), F.lit(float(loc["lon"])))
                        <= float(loc["radius_km"])))

        features = (events.where((in_box | by_name) & F.col("ActionGeo_FeatureID").isNotNull()
                                 & (F.col("ActionGeo_FeatureID") != ""))
                    .groupBy("ActionGeo_FeatureID", "ActionGeo_FullName", "geo_type")
                    .agg(F.count("*").alias("n"), F.first("lat").alias("lat"), F.first("lon").alias("lon"))
                    .orderBy(F.desc("n")).limit(args.top).toPandas())

        circle_places = (events.where(in_circle)
                         .groupBy("ActionGeo_FeatureID", "ActionGeo_FullName", "geo_type")
                         .agg(F.count("*").alias("n"))
                         .orderBy(F.desc("n")).limit(10).toPandas())

        print(f"\n=== {loc['id']} ({loc['name']})  configured={loc.get('feature_ids', [])} ===")
        print("-- Top FeatureIDs in region_bbox or matching name:")
        print(features.to_string(index=False) if len(features) else "  (none)")
        print(f"-- Top places inside {loc['radius_km']} km circle:")
        print(circle_places.to_string(index=False) if len(circle_places) else "  (none)")

    if args.pattern:
        named = (events.where(F.lower(F.coalesce("ActionGeo_FullName", F.lit(""))).rlike(args.pattern.lower()))
                 .groupBy("ActionGeo_FeatureID", "ActionGeo_FullName", "geo_type")
                 .agg(F.count("*").alias("n"), F.first("lat").alias("lat"), F.first("lon").alias("lon"))
                 .orderBy(F.desc("n")).limit(args.top * 3).toPandas())
        from common.evaluation import haversine_km
        nearest = []
        for row in named.itertuples(index=False):
            distances = [(float(haversine_km(loc["lat"], loc["lon"], row.lat, row.lon)), loc["id"])
                         for loc in config["locations"]]
            km, loc_id = min(distances)
            nearest.append(f"{loc_id} {km:.0f} km" if km == km else "")
        named["nearest_location"] = nearest
        print(f"\n=== place names matching /{args.pattern}/ anywhere ===")
        print(named.to_string(index=False) if len(named) else "  (none)")

    spark.stop()


if __name__ == "__main__":
    main()
