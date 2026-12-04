"""End-to-end test: replaying history through the live path gives the batch results.

producer (replay) -> Kafka -> Spark Structured Streaming scorer -> Redis / MongoDB,
compared point by point with the pandas batch reference on the same period:
2023-11-15 to 2023-12-20 (28-day warm-up, then the Dec 13-17 attacks).

Needs `docker compose up -d` (Kafka, Redis, MongoDB) and the slice data.
Each run uses its own topic prefix, Redis prefix and Mongo database, removed afterwards.

    .venv/bin/python -m pytest tests/test_live_matches_batch.py -q -s     # several minutes
"""

from __future__ import annotations

import socket
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
SLICE = ROOT / "slice_red_sea"
START, END = "2023-11-15", "2023-12-20"
KEYS = ["location_id", "loc_variant", "signal"]
TOL = dict(rtol=1e-9, atol=1e-9)
LOCAL_MONGO = "mongodb://localhost:27017"   # never $RISK_MONGO (Atlas)

sys.path.insert(0, str(ROOT))
from common import score_store  # noqa: E402
sys.path.insert(0, str(ROOT))
from common.config import load_config  # noqa: E402


def reachable(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("localhost", port)) == 0


pytestmark = pytest.mark.skipif(
    not all(reachable(p) for p in (9092, 6379, 27017)) or not (SLICE / "data" / "candidates").exists(),
    reason="needs docker compose services and slice data")


@pytest.fixture(scope="module", params=[["english", "translated"], ["english"]], ids=["both-streams", "english-only"])
def run(request, tmp_path_factory):
    import redis
    from pymongo import MongoClient

    tmp = tmp_path_factory.mktemp("live")
    config = load_config(SLICE / "config.yaml")
    config["period"]["start"], config["period"]["end"] = START, END
    config["streams"] = request.param
    config_path = tmp / "config.yaml"
    config_path.write_text(yaml.safe_dump(config))
    tag = f"t{int(time.time())}"

    subprocess.run([sys.executable, str(SLICE / "score.py"), "--config", str(config_path), "--out", str(tmp / "batch")],
                   check=True, capture_output=True)
    began = time.time()
    subprocess.run([sys.executable, str(ROOT / "live" / "producer.py"), "replay", "--config", str(config_path),
                    "--topic-prefix", tag,
                    "--start", START, "--end", END], check=True, capture_output=True)
    produced = time.time()
    scorer = subprocess.run([sys.executable, str(ROOT / "stream" / "scorer.py"), "--once", "--config", str(config_path),
                             "--topic-prefix", tag, "--redis-prefix", f"{tag}:", "--mongo", LOCAL_MONGO,
                             "--mongo-db", tag,
                             "--checkpoint", str(tmp / "checkpoint")], capture_output=True, text=True)
    assert scorer.returncode == 0, scorer.stderr[-3000:]
    print(f"\nreplay {produced - began:.0f}s, scoring {time.time() - produced:.0f}s")

    db = MongoClient(LOCAL_MONGO)[tag]
    live_scores = score_store.read_points(db)
    live_alerts = pd.DataFrame(list(db.alerts.find({}, {"_id": 0})))
    batches = pd.DataFrame(list(db.batches.find({}, {"_id": 0})))
    yield {"batch": tmp / "batch", "scores": live_scores, "alerts": live_alerts, "batches": batches}

    MongoClient(LOCAL_MONGO).drop_database(tag)
    r = redis.Redis()
    for key in r.scan_iter(f"{tag}:*", count=10000):
        r.delete(key)
    from kafka.admin import KafkaAdminClient
    admin = KafkaAdminClient(bootstrap_servers="localhost:9092")
    admin.delete_topics([f"{tag}.batches"])
    admin.close()


def test_every_batch_scored(run):
    expected = pd.date_range(START, pd.Timestamp(END) + pd.Timedelta(days=1), freq="15min", inclusive="left")
    assert len(run["batches"]) == len(expected)


def test_scores_match_batch(run):
    batch = pd.read_parquet(run["batch"] / "scores.parquet")
    live = run["scores"]
    merged = batch.merge(live, on=[*KEYS, "time"], how="left", suffixes=("_batch", "_live"), indicator=True)
    assert (merged["_merge"] == "both").all(), "live is missing points the batch has"
    for column in ("n_events", "S_norm", "mu", "sigma", "z", "level_pct"):   # S itself is not stored
        a = merged[f"{column}_batch"].to_numpy(dtype=float)
        b = merged[f"{column}_live"].to_numpy(dtype=float)
        bad = ~np.isclose(a, b, equal_nan=True, **TOL)
        assert not bad.any(), (f"{column}: {bad.sum()} of {len(a)} differ, max {np.nanmax(np.abs(a - b)):.3g}\n"
                               f"{merged.loc[bad, [*KEYS, 'time', f'{column}_batch', f'{column}_live']].head(8)}")


def test_alerts_match_batch(run):
    batch = pd.read_csv(run["batch"] / "alerts.csv", parse_dates=["time"])
    live = run["alerts"]
    left = set(map(tuple, batch[[*KEYS, "time"]].astype(str).to_numpy()))
    right = set(map(tuple, live[[*KEYS, "time"]].astype(str).to_numpy())) if len(live) else set()
    assert left == right, f"only batch: {sorted(left - right)[:5]}, only live: {sorted(right - left)[:5]}"
    assert len(left) > 0, "the test period should contain alerts"
