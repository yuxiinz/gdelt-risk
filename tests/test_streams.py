"""The `streams` setting: English-only scoring is consistent across implementations.

* pandas reference == Spark batch job, point by point, with streams: [english];
* English-only inputs are a strict subset of the two-stream inputs (the setting filters,
  it does not change anything else).

The live path with streams: [english] is covered by test_live_matches_batch.py.
Uses 2023-11-01 .. 2023-12-31 of the slice data (about 2 minutes).
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
SLICE = ROOT / "slice_red_sea"
DATA = SLICE / "data"
KEYS = ["location_id", "loc_variant", "signal"]
sys.path.insert(0, str(ROOT))
from common.config import load_config  # noqa: E402

pytestmark = pytest.mark.skipif(not (DATA / "candidates" / "mentions").exists(), reason="slice data not downloaded")


def config_for(tmp: Path, streams: list[str]) -> Path:
    config = load_config(SLICE / "config.yaml")
    config["period"]["start"], config["period"]["end"] = "2023-11-01", "2023-12-31"
    config["streams"] = streams
    path = tmp / f"config_{'_'.join(streams)}.yaml"
    path.write_text(yaml.safe_dump(config))
    return path


@pytest.fixture(scope="module")
def outputs(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("streams")
    english, both = config_for(tmp, ["english"]), config_for(tmp, ["english", "translated"])
    for name, config in (("pandas_en", english), ("pandas_both", both)):
        subprocess.run([sys.executable, str(SLICE / "score.py"), "--config", str(config), "--out", str(tmp / name)],
                       check=True, capture_output=True)
    subprocess.run([sys.executable, str(ROOT / "batch" / "score_spark.py"), "--config", str(english),
                    "--events", str(DATA / "candidates" / "events"), "--mentions", str(DATA / "candidates" / "mentions"),
                    "--counts", str(DATA / "counts" / "events"), "--disruptions", str(DATA / "disruptions.csv"),
                    "--out", str(tmp / "spark_en"), "--shuffle-partitions", "16"], check=True, capture_output=True)
    version = load_config(english)["rules"]["version"]
    return {"tmp": tmp, "version": version}


def spark(outputs, name: str) -> pd.DataFrame:
    frame = pd.read_parquet(outputs["tmp"] / "spark_en" / name / f"rules_version={outputs['version']}")
    for column in ("location_id", "loc_variant", "signal"):
        if column in frame:
            frame[column] = frame[column].astype(str)
    for column in frame.columns:
        if isinstance(frame[column].dtype, pd.DatetimeTZDtype):
            frame[column] = frame[column].dt.tz_convert("UTC").dt.tz_localize(None)
    return frame


def test_english_only_events_are_english(outputs):
    events = pd.read_parquet(outputs["tmp"] / "pandas_en" / "relevant_events.parquet")
    assert set(events["stream"].astype(str)) == {"english"}


def test_english_only_is_a_subset(outputs):
    cols = ["event_id", "location_id", "loc_variant"]
    en = pd.read_parquet(outputs["tmp"] / "pandas_en" / "relevant_events.parquet")[cols]
    both = pd.read_parquet(outputs["tmp"] / "pandas_both" / "relevant_events.parquet")[cols]
    a, b = set(map(tuple, en.to_numpy())), set(map(tuple, both.to_numpy()))
    assert a < b


def test_english_only_spark_matches_pandas(outputs):
    ref = pd.read_parquet(outputs["tmp"] / "pandas_en" / "scores.parquet")
    merged = ref.merge(spark(outputs, "score_15min"), on=[*KEYS, "time"], how="outer",
                       suffixes=("_pd", "_sp"), indicator=True)
    assert (merged["_merge"] == "both").all()
    for column in ("S", "n_events", "S_norm", "mu", "sigma", "z", "level_pct"):
        x, y = merged[f"{column}_pd"].to_numpy(float), merged[f"{column}_sp"].to_numpy(float)
        assert np.isclose(x, y, rtol=1e-9, atol=1e-9, equal_nan=True).all(), column
    ref_alerts = pd.read_csv(outputs["tmp"] / "pandas_en" / "alerts.csv", parse_dates=["time"])
    a = set(map(tuple, ref_alerts[[*KEYS, "time"]].astype(str).to_numpy()))
    b = set(map(tuple, spark(outputs, "alerts")[[*KEYS, "time"]].astype(str).to_numpy()))
    assert a == b and len(a) > 0
