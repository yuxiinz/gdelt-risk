"""Ingest test: the distributed downloader produces the archive the pipeline expects.

Downloads one real GDELT day with batch/ingest_spark.py, then checks that
  * per-file row counts equal the slice's counts for that day (same files, same parser);
  * scoring from the ingested canonical layer gives exactly the same relevant events and
    scores as scoring from the slice's filtered candidates (the slice is a subset that
    must not change results).

Downloads about 40 MB, so it only runs when asked:
    RUN_NETWORK_TESTS=1 .venv/bin/python -m pytest tests/test_ingest.py -q
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "slice_red_sea" / "data"
DAY = "2023-12-15"
sys.path.insert(0, str(ROOT))
from common.config import load_config  # noqa: E402

pytestmark = pytest.mark.skipif(os.environ.get("RUN_NETWORK_TESTS") != "1" or not (DATA / "candidates").exists(),
                                reason="set RUN_NETWORK_TESTS=1 (downloads one GDELT day); needs slice data")


def spark_score(config: Path, events: str, mentions: str, counts: str, out: Path) -> None:
    subprocess.run([sys.executable, str(ROOT / "batch" / "score_spark.py"), "--config", str(config),
                    "--events", events, "--mentions", mentions, "--counts", counts,
                    "--disruptions", str(DATA / "disruptions.csv"), "--out", str(out), "--shuffle-partitions", "8"],
                   check=True, capture_output=True)


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("ingest")
    subprocess.run([sys.executable, str(ROOT / "batch" / "ingest_spark.py"), "--start", DAY, "--end", DAY,
                    "--out", str(tmp / "lake")], check=True, capture_output=True)
    config = load_config(ROOT / "slice_red_sea" / "config.yaml")
    config["period"]["start"] = config["period"]["end"] = DAY
    config_path = tmp / "config.yaml"
    config_path.write_text(yaml.safe_dump(config))
    lake = tmp / "lake"
    spark_score(config_path, str(lake / "canonical" / "gdelt_events"), str(lake / "canonical" / "gdelt_mentions"),
                str(lake / "counts" / "gdelt_events"), tmp / "from_lake")
    spark_score(config_path, str(DATA / "candidates" / "events"), str(DATA / "candidates" / "mentions"),
                str(DATA / "counts" / "events"), tmp / "from_slice")
    return {"lake": lake, "a": tmp / "from_lake", "b": tmp / "from_slice", "version": config["rules"]["version"]}


def test_file_counts_match_slice(run):
    stamp = DAY.replace("-", "")
    lake = pd.read_parquet(run["lake"] / "counts" / "gdelt_events")
    lake["stream"] = lake["stream"].astype(str)
    sliced = pd.read_parquet(DATA / "counts" / "events", filters=[("batch", ">=", stamp + "000000"),
                                                                  ("batch", "<=", stamp + "234500")])
    sliced["stream"] = sliced["stream"].astype(str)
    a = lake.set_index(["batch", "stream"])["rows"].sort_index()
    b = sliced.set_index(["batch", "stream"])["rows"].sort_index()
    pd.testing.assert_series_equal(a, b, check_dtype=False)


def test_same_relevant_events(run):
    path = f"relevant_events/rules_version={run['version']}"
    cols = ["event_id", "location_id", "loc_variant", "incident"]
    a = pd.read_parquet(run["a"] / path)[cols].astype(str).sort_values(cols).reset_index(drop=True)
    b = pd.read_parquet(run["b"] / path)[cols].astype(str).sort_values(cols).reset_index(drop=True)
    assert len(a) > 0
    pd.testing.assert_frame_equal(a, b)


def test_same_scores(run):
    path = f"score_15min/rules_version={run['version']}"
    keys = ["location_id", "loc_variant", "signal", "time"]
    a = pd.read_parquet(run["a"] / path)
    b = pd.read_parquet(run["b"] / path)
    for f in (a, b):
        f["location_id"] = f["location_id"].astype(str)
    merged = a.merge(b, on=keys, suffixes=("_lake", "_slice"), how="outer", indicator=True)
    assert (merged["_merge"] == "both").all()
    for column in ("S", "n_events", "S_norm"):
        assert np.allclose(merged[f"{column}_lake"], merged[f"{column}_slice"], rtol=1e-9, atol=1e-9), column
