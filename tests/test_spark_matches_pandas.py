"""Regression test: the Spark batch job must reproduce the pandas slice exactly.

The pandas slice (slice_red_sea/score.py) is the reference implementation that was
checked by hand against the Red Sea case. The Spark job (batch/score_spark.py) is
what runs at scale. This test runs both on the slice data and compares every
intermediate output, so any change to either side that alters results fails here.

    .venv/bin/python -m pytest tests/ -q          # about 1.5 minutes

Needs the slice data (slice_red_sea/data/candidates, counts, disruptions.csv);
run slice_red_sea/fetch_filter.py and portwatch_labels.py first.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
SLICE = ROOT / "slice_red_sea"
DATA = SLICE / "data"
KEYS = ["location_id", "loc_variant", "signal"]
TOL = dict(rtol=1e-9, atol=1e-9)
sys.path.insert(0, str(ROOT))
from common.config import load_config  # noqa: E402

pytestmark = pytest.mark.skipif(not (DATA / "candidates" / "mentions").exists(),
                                reason="slice data not downloaded")


@pytest.fixture(scope="session")
def outputs(tmp_path_factory) -> dict[str, Path]:
    spark_out = tmp_path_factory.mktemp("spark")
    subprocess.run([sys.executable, str(SLICE / "score.py")], check=True, capture_output=True)
    subprocess.run([
        sys.executable, str(ROOT / "batch" / "score_spark.py"),
        "--config", str(SLICE / "config.yaml"),
        "--events", str(DATA / "candidates" / "events"),
        "--mentions", str(DATA / "candidates" / "mentions"),
        "--counts", str(DATA / "counts" / "events"),
        "--disruptions", str(DATA / "disruptions.csv"),
        "--out", str(spark_out), "--shuffle-partitions", "24",
    ], check=True, capture_output=True)
    version = load_config(SLICE / "config.yaml")["rules"]["version"]
    return {"pandas": DATA / "results", "spark": spark_out, "version": version}


def read_spark(outputs, name: str) -> pd.DataFrame:
    frame = pd.read_parquet(outputs["spark"] / name / f"rules_version={outputs['version']}")
    for column in ("location_id", "loc_variant", "signal"):
        if column in frame:
            frame[column] = frame[column].astype(str)
    for column in frame.columns:
        if isinstance(frame[column].dtype, pd.DatetimeTZDtype):
            frame[column] = frame[column].dt.tz_convert("UTC").dt.tz_localize(None)
    return frame


def test_same_events_tied_to_same_locations(outputs):
    pdf = pd.read_parquet(outputs["pandas"] / "relevant_events.parquet")
    sdf = read_spark(outputs, "relevant_events")
    cols = ["event_id", "location_id", "loc_variant"]
    left = set(map(tuple, pdf[cols].astype(str).to_numpy()))
    right = set(map(tuple, sdf[cols].astype(str).to_numpy()))
    assert left == right, f"only pandas: {len(left - right)}, only spark: {len(right - left)}"


def test_same_incident_grouping(outputs):
    """Incident ids differ between implementations; the partition of events must not."""
    def partition(frame: pd.DataFrame) -> set:
        return {(loc, var, frozenset(g["event_id"]))
                for (loc, var, _), g in frame.groupby(["location_id", "loc_variant", "incident"])}
    pdf = pd.read_parquet(outputs["pandas"] / "relevant_events.parquet")
    sdf = read_spark(outputs, "relevant_events")
    assert partition(pdf) == partition(sdf)


def test_scores_match_point_by_point(outputs):
    pdf = pd.read_parquet(outputs["pandas"] / "scores.parquet")
    sdf = read_spark(outputs, "score_15min")
    merged = pdf.merge(sdf, on=[*KEYS, "time"], how="outer", suffixes=("_pd", "_sp"), indicator=True)
    assert (merged["_merge"] == "both").all(), merged["_merge"].value_counts().to_dict()
    assert len(merged) == len(pdf) == len(sdf)
    for column in ("S", "n_events", "S_norm", "mu", "sigma", "z", "level_pct"):
        a = merged[f"{column}_pd"].to_numpy(dtype=float)
        b = merged[f"{column}_sp"].to_numpy(dtype=float)
        bad = ~np.isclose(a, b, equal_nan=True, **TOL)
        assert not bad.any(), (f"{column}: {bad.sum()} of {len(a)} points differ, max abs diff "
                               f"{np.nanmax(np.abs(a - b)):.3g}\n{merged.loc[bad, [*KEYS, 'time']].head()}")


def test_alerts_identical(outputs):
    pdf = pd.read_csv(outputs["pandas"] / "alerts.csv", parse_dates=["time"])
    sdf = read_spark(outputs, "alerts")
    left = set(map(tuple, pdf[[*KEYS, "time"]].astype(str).to_numpy()))
    right = set(map(tuple, sdf[[*KEYS, "time"]].astype(str).to_numpy()))
    assert left == right, f"only pandas: {sorted(left - right)[:5]}, only spark: {sorted(right - left)[:5]}"


def test_summary_identical(outputs):
    pdf = pd.read_csv(outputs["pandas"] / "summary.csv", dtype=str).fillna("None")
    sdir = outputs["spark"] / "summary" / f"rules_version={outputs['version']}"
    sdf = pd.read_csv(next(sdir.glob("part-*.csv")), dtype=str).fillna("None")
    pdf, sdf = (f.sort_values(KEYS).reset_index(drop=True) for f in (pdf, sdf))
    sdf = sdf[pdf.columns]
    norm = lambda f: f.replace({"nan": "None", "NaT": "None"})  # noqa: E731
    pd.testing.assert_frame_equal(norm(pdf), norm(sdf))
