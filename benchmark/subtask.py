"""The benchmark subtask, defined once so that every engine computes exactly the same thing.

Subtask: "event filter + location match + daily count", the scan-heavy front of the scoring job.
  1. keep events with a CAMEO weight (code override, else root weight) whose GDELT date is at most
     max_event_age_days before DATEADDED (or has no date);
  2. match each to every platform location: city-level geocode within radius_km of the location
     (great-circle distance), or ActionGeo_FeatureID in the location's feature_ids ("gazetteer");
  3. per (location, UTC day of DATEADDED): number of events and the sum of their weights.

Output rows: location_id, day (YYYYMMDD), n_events, weight_sum (rounded to 6 decimals).
No de-duplication: GDELT event ids are unique within the archive.

Engines: Spark (benchmark/subtask_spark.py), Dask (subtask_dask.py), Hadoop Streaming MapReduce
(mr_mapper.py / mr_reducer.py). The parameters travel as a small JSON spec (`spec_from_config`).
"""

from __future__ import annotations

import json
import math
from datetime import date

# Benchmark sizes as time spans of the canonical layer (2022-01..2026-11 is 100%).
SIZES = {
    "1": ("2024-06-01", "2024-06-18"),     # 18 days
    "10": ("2024-01-01", "2024-06-30"),    # 6 months
    "100": ("2022-01-01", "2026-11-30"),   # about 5 years
}
COLUMNS = ["DATEADDED", "SQLDATE", "EventRootCode", "EventCode", "ActionGeo_Type", "ActionGeo_Lat",
           "ActionGeo_Long", "ActionGeo_FeatureID"]


def spec_from_config(config: dict) -> dict:
    rules = config["rules"]
    return {"root_weights": {str(k): float(v) for k, v in rules["root_weights"].items()},
            "code_overrides": {str(k): float(v) for k, v in rules["event_code_overrides"].items()},
            "city_geo_types": [str(int(t)) for t in rules["city_geo_types"]],
            "max_age_days": int(rules["max_event_age_days"]),
            "locations": [{"id": loc["id"], "lat": float(loc["lat"]), "lon": float(loc["lon"]),
                           "radius_km": float(loc["radius_km"]),
                           "feature_ids": [str(f) for f in loc.get("feature_ids", [])]}
                          for loc in config["locations"]]}


def batch_bounds(size: str) -> tuple[str, str]:
    """Inclusive batch-stamp bounds of a size."""
    start, end = SIZES[size]
    return start.replace("-", "") + "000000", end.replace("-", "") + "234500"


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    a = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(a))


def weight(spec: dict, root: str, code: str) -> float | None:
    if code in spec["code_overrides"]:
        return spec["code_overrides"][code]
    return spec["root_weights"].get(root)


def too_old(spec: dict, dateadded: str, sqldate: str) -> bool:
    if not sqldate or len(sqldate) != 8:
        return False
    try:
        added = date(int(dateadded[:4]), int(dateadded[4:6]), int(dateadded[6:8]))
        happened = date(int(sqldate[:4]), int(sqldate[4:6]), int(sqldate[6:8]))
    except ValueError:
        return False
    return (added - happened).days > spec["max_age_days"]


def match(spec: dict, row: dict) -> list[tuple[str, str, float]]:
    """(location_id, day, weight) for one event row (dict of COLUMNS, strings or None)."""
    w = weight(spec, row["EventRootCode"] or "", row["EventCode"] or "")
    if w is None or too_old(spec, row["DATEADDED"], row["SQLDATE"] or ""):
        return []
    city = (row["ActionGeo_Type"] or "") in spec["city_geo_types"]
    lat = lon = None
    if city:
        try:
            lat, lon = float(row["ActionGeo_Lat"]), float(row["ActionGeo_Long"])
        except (TypeError, ValueError):
            city = False
    day, feature = row["DATEADDED"][:8], row["ActionGeo_FeatureID"] or ""
    out = []
    for loc in spec["locations"]:
        if (city and haversine_km(lat, lon, loc["lat"], loc["lon"]) <= loc["radius_km"]) or feature in loc["feature_ids"]:
            out.append((loc["id"], day, w))
    return out


def dump_spec(spec: dict, path) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(spec, handle)


def load_spec(path) -> dict:
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)
