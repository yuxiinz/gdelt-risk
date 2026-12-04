"""Check that every engine produced the same subtask output (rows and values).

    python3 benchmark/compare_subtask.py spark=<dir or csv> dask=<csv> mapreduce=<tsv file or dir>
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

KEYS = ["location_id", "day"]


def read(kind: str, path: str) -> pd.DataFrame:
    p = Path(path)
    files = sorted(p.glob("part-*")) if p.is_dir() else [p]
    if kind == "mapreduce":
        frames = [pd.read_csv(f, sep="\t", header=None, names=[*KEYS, "n_events", "weight_sum"], dtype={"day": str})
                  for f in files if f.stat().st_size]
    else:
        frames = [pd.read_csv(f, dtype={"day": str}) for f in files if f.stat().st_size]
    frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=[*KEYS, "n_events", "weight_sum"])
    return frame[[*KEYS, "n_events", "weight_sum"]].sort_values(KEYS).reset_index(drop=True)


def main() -> None:
    outputs = dict(arg.split("=", 1) for arg in sys.argv[1:])
    frames = {kind: read(kind, path) for kind, path in outputs.items()}
    (ref_kind, ref), failures = next(iter(frames.items())), 0
    for kind, frame in frames.items():
        merged = ref.merge(frame, on=KEYS, how="outer", suffixes=("_ref", "_x"), indicator=True)
        missing = int((merged["_merge"] != "both").sum())
        both = merged[merged["_merge"] == "both"]
        counts = int((both["n_events_ref"] != both["n_events_x"]).sum())
        weights = int(((both["weight_sum_ref"] - both["weight_sum_x"]).abs() > 1e-6).sum())
        ok = not (missing or counts or weights)
        failures += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {kind}: {len(frame)} rows; vs {ref_kind}: {missing} rows on one side only, "
              f"{counts} counts and {weights} weight sums differ")
    print("ALL ENGINES AGREE" if not failures else f"{failures} ENGINE(S) DISAGREE")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
