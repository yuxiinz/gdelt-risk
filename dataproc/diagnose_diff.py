"""Explain where a Spark output differs from the pandas reference (run after compare_outputs.py fails).

    python3 dataproc/diagnose_diff.py --spark-out dataproc/month_out \
        --pandas-out dataproc/expected/2023-11-01_2023-12-31

Prints: relevant events only on one side (by location / variant, by day, samples), events on
both sides whose time / weight / incident differ, and score points whose n_events differ (by
series and by day). The output is short enough to paste back.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd
import yaml  # noqa: F401

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.config import load_config  # noqa: E402

from compare_outputs import read_spark

COLS = ["event_id", "location_id", "loc_variant"]
SHOW = ["event_id", "location_id", "loc_variant", "added", "EventCode", "ActionGeo_Type", "ActionGeo_FeatureID",
        "lat", "lon", "ActionGeo_FullName"]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--spark-out", type=Path, required=True)
    parser.add_argument("--pandas-out", type=Path, required=True)
    parser.add_argument("--config", type=Path,
                        default=Path(__file__).resolve().parent.parent / "slice_red_sea" / "config.yaml")
    args = parser.parse_args()
    version = load_config(args.config)["rules"]["version"]
    pd.set_option("display.width", 200)
    pd.set_option("display.max_columns", 20)
    pd.set_option("display.max_colwidth", 40)

    ref = pd.read_parquet(args.pandas_out / "relevant_events.parquet")
    spk = read_spark(args.spark_out, "relevant_events", version)
    for f in (ref, spk):
        f["event_id"] = f["event_id"].astype("int64")
        f["added"] = pd.to_datetime(f["added"])
    print(f"relevant events: reference {len(ref)}, spark {len(spk)}")
    print(f"distinct event ids: reference {ref.event_id.nunique()}, spark {spk.event_id.nunique()}")
    print(f"spark duplicate (event, location, variant) rows: {spk.duplicated(COLS).sum()}")

    m = ref.merge(spk, on=COLS, how="outer", suffixes=("_ref", "_spk"), indicator=True)
    for side, label in (("left_only", "only reference"), ("right_only", "only spark")):
        part = m[m["_merge"] == side]
        print(f"\n== {label}: {len(part)} rows")
        if part.empty:
            continue
        print(part.groupby(["location_id", "loc_variant"]).size().to_string())
        suffix = "_ref" if side == "left_only" else "_spk"
        day = part[f"added{suffix}"].dt.date
        print("by day (first 15):", day.value_counts().sort_index().head(15).to_dict())
        print("days affected:", day.nunique(), "range", day.min(), "..", day.max())
        show = [c for c in SHOW if c in COLS or f"{c}{suffix}" in part]
        sample = part[[c if c in COLS else f"{c}{suffix}" for c in show]].head(8)
        sample.columns = show
        print(sample.to_string(index=False))

    both = m[m["_merge"] == "both"]
    print(f"\n== on both sides: {len(both)} rows")
    for column in ("added", "weight", "incident_weight"):
        if f"{column}_ref" in both and f"{column}_spk" in both:
            bad = both[both[f"{column}_ref"] != both[f"{column}_spk"]]
            print(f"{column} differs: {len(bad)}")
            if len(bad):
                print(bad[[*COLS, f"{column}_ref", f"{column}_spk"]].head(5).to_string(index=False))

    ps = pd.read_parquet(args.pandas_out / "scores.parquet")
    ss = read_spark(args.spark_out, "score_15min", version)
    keys = ["location_id", "loc_variant", "signal", "time"]
    s = ps.merge(ss, on=keys, suffixes=("_ref", "_spk"))
    bad = s[s["n_events_ref"] != s["n_events_spk"]]
    print(f"\n== score points with different n_events: {len(bad)}")
    if len(bad):
        print(bad.groupby(["location_id", "loc_variant", "signal"]).size().to_string())
        print("first", bad["time"].min(), "last", bad["time"].max())
        print("by day (first 15):", bad["time"].dt.date.value_counts().sort_index().head(15).to_dict())
        diff = bad["n_events_spk"] - bad["n_events_ref"]
        print("spark - reference: min", diff.min(), "median", diff.median(), "max", diff.max())
        print(bad[[*keys, "n_events_ref", "n_events_spk", "S_ref", "S_spk"]].head(8).to_string(index=False))


if __name__ == "__main__":
    main()
