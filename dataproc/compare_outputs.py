"""Compare a Spark job's output (e.g. copied back from HDFS) with a reference run.

    python dataproc/compare_outputs.py --spark-out dataproc/slice_out --pandas-out dataproc/pandas_out
    python dataproc/compare_outputs.py --spark-out dataproc/yarn_out --spark-ref dataproc/local_out

The reference is either the pandas slice output (--pandas-out) or another Spark output
(--spark-ref, e.g. the same job run with master local[*] on the login node).

Same checks as tests/test_spark_matches_pandas.py: events tied to locations, incident
grouping, every score point (S, n_events, S_norm, mu, sigma, z, level_pct) and alerts.
Prints one line per check and exits non-zero on any mismatch.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import yaml  # noqa: F401

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.config import load_config  # noqa: E402

KEYS = ["location_id", "loc_variant", "signal"]


def read_spark(base: Path, name: str, version: str) -> pd.DataFrame:
    frame = pd.read_parquet(base / name / f"rules_version={version}")
    for column in ("location_id", "loc_variant", "signal"):
        if column in frame:
            frame[column] = frame[column].astype(str)
    for column in frame.columns:
        if isinstance(frame[column].dtype, pd.DatetimeTZDtype):
            frame[column] = frame[column].dt.tz_convert("UTC").dt.tz_localize(None)
    return frame


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--spark-out", type=Path, required=True)
    ref = parser.add_mutually_exclusive_group(required=True)
    ref.add_argument("--pandas-out", type=Path)
    ref.add_argument("--spark-ref", type=Path)
    parser.add_argument("--config", type=Path, default=Path(__file__).resolve().parent.parent / "slice_red_sea" / "config.yaml")
    args = parser.parse_args()
    version = load_config(args.config)["rules"]["version"]
    failures = 0

    def report(name: str, ok: bool, detail: str = "") -> None:
        nonlocal failures
        failures += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}{('  ' + detail) if detail else ''}")

    if args.spark_ref:
        pe = read_spark(args.spark_ref, "relevant_events", version)
        ps = read_spark(args.spark_ref, "score_15min", version)
        pa = read_spark(args.spark_ref, "alerts", version)
    else:
        pe = pd.read_parquet(args.pandas_out / "relevant_events.parquet")
        ps = pd.read_parquet(args.pandas_out / "scores.parquet")
        pa = pd.read_csv(args.pandas_out / "alerts.csv", parse_dates=["time"])
    se = read_spark(args.spark_out, "relevant_events", version)
    cols = ["event_id", "location_id", "loc_variant"]
    a, b = set(map(tuple, pe[cols].astype(str).to_numpy())), set(map(tuple, se[cols].astype(str).to_numpy()))
    report("events tied to locations", a == b, f"{len(a)} rows; only reference {len(a - b)}, only spark {len(b - a)}")

    def partition(frame):
        return {(l, v, frozenset(g["event_id"].astype(str))) for (l, v, _), g in
                frame.groupby(["location_id", "loc_variant", "incident"])}
    report("incident grouping", partition(pe) == partition(se))

    ss = read_spark(args.spark_out, "score_15min", version)
    ps_dups = int(ps.duplicated([*KEYS, "time"]).sum())
    ss_dups = int(ss.duplicated([*KEYS, "time"]).sum())
    if ps_dups or ss_dups:
        report("same score points", False, f"duplicate keys: reference={ps_dups}, spark={ss_dups}")
    else:
        merged = ps.merge(ss, on=[*KEYS, "time"], how="outer", suffixes=("_pd", "_sp"), indicator=True,
                          validate="one_to_one")
        report("same score points", (merged["_merge"] == "both").all(), f"{len(ps)} reference, {len(ss)} spark")
        both = merged[merged["_merge"] == "both"]
        for column in ("S", "n_events", "S_norm", "mu", "sigma", "z", "level_pct"):
            x, y = both[f"{column}_pd"].to_numpy(float), both[f"{column}_sp"].to_numpy(float)
            bad = ~np.isclose(x, y, rtol=1e-9, atol=1e-9, equal_nan=True)
            report(f"score column {column}", not bad.any(), f"{bad.sum()} of {len(x)} differ")

    sa = read_spark(args.spark_out, "alerts", version)
    a = set(map(tuple, pa[[*KEYS, "time"]].astype(str).to_numpy()))
    b = set(map(tuple, sa[[*KEYS, "time"]].astype(str).to_numpy()))
    report("alerts", a == b, f"{len(a)} alerts; only reference {len(a - b)}, only spark {len(b - a)}")
    print("ALL CHECKS PASSED" if failures == 0 else f"{failures} CHECK(S) FAILED")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
