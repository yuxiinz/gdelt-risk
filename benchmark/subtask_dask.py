"""Benchmark subtask in Dask (single machine, process pool): filter, location match, daily counts.
See subtask.py. Reads a local copy of the canonical events (Dask has no HDFS access here; the copy
time is measured separately by run_benchmark.sh).

    python3 benchmark/subtask_dask.py --config C --events <local dir> --size 10 --out out.csv --workers 16

Prints one line: engine, rows, seconds.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from benchmark.subtask import COLUMNS, SIZES, spec_from_config  # noqa: E402
from common.config import load_config  # noqa: E402


def match_partition(df: pd.DataFrame, spec: dict, lo: str, hi: str) -> pd.DataFrame:
    """Vectorised version of subtask.match for one partition."""
    df = df[(df["batch"] >= lo) & (df["batch"] <= hi)]
    w = df["EventCode"].map(spec["code_overrides"]).fillna(df["EventRootCode"].map(spec["root_weights"]))
    added = pd.to_datetime(df["DATEADDED"].str[:8], format="%Y%m%d", errors="coerce")
    happened = pd.to_datetime(df["SQLDATE"], format="%Y%m%d", errors="coerce")
    age = (added - happened).dt.days
    keep = w.notna() & (age.isna() | (age <= spec["max_age_days"]))
    df, w = df[keep], w[keep]
    city = df["ActionGeo_Type"].isin(spec["city_geo_types"]).to_numpy()
    lat = np.radians(pd.to_numeric(df["ActionGeo_Lat"], errors="coerce").to_numpy())
    lon = np.radians(pd.to_numeric(df["ActionGeo_Long"], errors="coerce").to_numpy())
    feature = df["ActionGeo_FeatureID"].fillna("")
    day = df["DATEADDED"].str[:8].to_numpy()
    parts = []
    for loc in spec["locations"]:
        la, lo_ = np.radians(loc["lat"]), np.radians(loc["lon"])
        a = np.sin((la - lat) / 2) ** 2 + np.cos(lat) * np.cos(la) * np.sin((lo_ - lon) / 2) ** 2
        with np.errstate(invalid="ignore"):
            near = city & (6371.0 * 2 * np.arcsin(np.sqrt(a)) <= loc["radius_km"])
        hit = near | feature.isin(loc["feature_ids"]).to_numpy()
        if hit.any():
            parts.append(pd.DataFrame({"location_id": loc["id"], "day": day[hit], "w": w.to_numpy()[hit]}))
    if not parts:
        return pd.DataFrame({"location_id": pd.Series(dtype="object"), "day": pd.Series(dtype="object"),
                             "w": pd.Series(dtype="float64")})
    return pd.concat(parts, ignore_index=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", required=True)
    parser.add_argument("--events", required=True)
    parser.add_argument("--size", choices=list(SIZES))
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--out", required=True)
    parser.add_argument("--workers", type=int, default=16)
    args = parser.parse_args()
    import dask
    import dask.dataframe as dd

    start, end = SIZES[args.size] if args.size else (args.start, args.end)
    lo, hi = start.replace("-", "") + "000000", end.replace("-", "") + "234500"
    spec = spec_from_config(load_config(args.config))
    began = time.time()
    events = dd.read_parquet(args.events, columns=[*COLUMNS, "batch"],
                             filters=[("batch", ">=", lo), ("batch", "<=", hi)])
    meta = pd.DataFrame({"location_id": pd.Series(dtype="object"), "day": pd.Series(dtype="object"),
                         "w": pd.Series(dtype="float64")})
    matched = events.map_partitions(match_partition, spec, lo, hi, meta=meta)
    with dask.config.set(scheduler="processes", num_workers=args.workers):
        daily = matched.groupby(["location_id", "day"])["w"].agg(["count", "sum"]).compute()
    daily = daily.reset_index().rename(columns={"count": "n_events", "sum": "weight_sum"})
    daily["weight_sum"] = daily["weight_sum"].round(6)
    daily.to_csv(args.out, index=False)
    print(f"RESULT engine=dask rows={len(daily)} seconds={time.time() - began:.1f}", flush=True)


if __name__ == "__main__":
    main()
