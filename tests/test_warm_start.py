"""Warm start test: batch (A) + bootstrap snapshot + live replay == one batch run (B).

  A: Spark batch job on 2023-11-15 .. 2023-12-05, then batch/bootstrap_live.py writes the
     live state as of 2023-12-05 23:45 twice: straight into Redis (--target redis), and as a
     snapshot in MongoDB that live/load_snapshot.py replays into Redis (--target snapshot, the
     cluster -> Atlas -> PC path). Both Redis key spaces must be identical.
  live: producer replays ONLY 2023-12-06 .. 2023-12-20; the scorer continues from the snapshot.
  B: pandas reference on 2023-11-15 .. 2023-12-20.

Every score point (bootstrapped history and live continuation) and every alert must equal B.
This also checks causality: A never saw data after Dec 5, yet its scores must equal B's.

Needs `docker compose --profile local-mongo up -d` and the slice data.

    .venv/bin/python -m pytest tests/test_warm_start.py -q -s     # about 5 minutes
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
DATA = SLICE / "data"
START, SNAPSHOT, END = "2023-11-15", "2023-12-05", "2023-12-20"
KEYS = ["location_id", "loc_variant", "signal"]
TOL = dict(rtol=1e-9, atol=1e-9)
LOCAL_MONGO = "mongodb://localhost:27017"   # never $RISK_MONGO (Atlas)
# The live config stores only these series; the default stores all twelve per location.
SUBSET = [["gazetteer", "incident"], ["gazetteer", "event"], ["gazetteer", "count"], ["circle", "incident"]]

sys.path.insert(0, str(ROOT))
from common import score_store  # noqa: E402
sys.path.insert(0, str(ROOT))
from common.config import load_config  # noqa: E402


def reachable(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("localhost", port)) == 0


pytestmark = pytest.mark.skipif(
    not all(reachable(p) for p in (9092, 6379, 27017)) or not (DATA / "candidates").exists(),
    reason="needs docker compose services and slice data")


def step(cmd: list[str], name: str) -> float:
    began = time.time()
    done = subprocess.run([sys.executable, *cmd], capture_output=True, text=True)
    assert done.returncode == 0, f"{name} failed:\n{done.stderr[-3000:]}"
    return time.time() - began


def redis_dump(r, prefix: str) -> dict:
    out = {}
    for key in r.scan_iter(f"{prefix}*", count=10000):
        kind = r.type(key).decode()
        value = {"string": lambda: r.get(key), "hash": lambda: r.hgetall(key), "set": lambda: r.smembers(key),
                 "list": lambda: r.lrange(key, 0, -1), "zset": lambda: r.zrange(key, 0, -1, withscores=True)}[kind]()
        out[key.decode()[len(prefix):]] = (kind, value)
    return out


@pytest.fixture(scope="module", params=[None, SUBSET], ids=["all-series", "live-subset"])
def run(request, tmp_path_factory):
    import redis
    from kafka.admin import KafkaAdminClient
    from pymongo import MongoClient

    tmp = tmp_path_factory.mktemp("warm")
    base = load_config(SLICE / "config.yaml")
    if request.param:
        base["series"] = request.param
    configs = {}
    for name, end in (("A", SNAPSHOT), ("B", END)):
        config = {**base, "period": {**base["period"], "start": START, "end": end}}
        configs[name] = tmp / f"{name}.yaml"
        configs[name].write_text(yaml.safe_dump(config))
    tag = f"w{int(time.time())}"
    data = ["--mentions", str(DATA / "candidates" / "mentions"), "--counts", str(DATA / "counts" / "events")]
    timings = {
        "batch A (Spark)": step([str(ROOT / "batch" / "score_spark.py"), "--config", str(configs["A"]),
                                 "--events", str(DATA / "candidates" / "events"), *data,
                                 "--disruptions", str(DATA / "disruptions.csv"), "--out", str(tmp / "A"),
                                 "--shuffle-partitions", "16"], "batch A"),
        "bootstrap to Redis": step([str(ROOT / "batch" / "bootstrap_live.py"), "--config", str(configs["A"]),
                                    "--batch-out", str(tmp / "A"), *data, "--redis-prefix", f"{tag}d:",
                                    "--mongo", LOCAL_MONGO, "--mongo-db", f"{tag}d"], "bootstrap to Redis"),
        "bootstrap to snapshot": step([str(ROOT / "batch" / "bootstrap_live.py"), "--config", str(configs["A"]),
                                       "--batch-out", str(tmp / "A"), *data, "--target", "snapshot",
                                       "--mongo", LOCAL_MONGO, "--mongo-db", tag], "bootstrap to snapshot"),
        "load snapshot": step([str(ROOT / "live" / "load_snapshot.py"), "--mongo", LOCAL_MONGO, "--mongo-db", tag,
                               "--redis-prefix", f"{tag}:", "--config-out", str(tmp / "from_snapshot.yaml")],
                              "load snapshot"),
    }
    r = redis.Redis()
    direct, loaded = redis_dump(r, f"{tag}d:"), redis_dump(r, f"{tag}:")
    timings.update({
        "replay Dec 6-20": step([str(ROOT / "live" / "producer.py"), "replay", "--config", str(configs["B"]),
                                 "--topic-prefix", tag, "--start", "2023-12-06", "--end", END], "producer"),
        "live scorer": step([str(ROOT / "stream" / "scorer.py"), "--once", "--config", str(configs["B"]),
                             "--topic-prefix", tag, "--redis-prefix", f"{tag}:", "--mongo", LOCAL_MONGO,
                             "--mongo-db", tag, "--checkpoint", str(tmp / "checkpoint")], "scorer"),
        "batch B (pandas)": step([str(SLICE / "score.py"), "--config", str(configs["B"]), "--out", str(tmp / "B")],
                                 "batch B"),
    })
    print("\n" + ", ".join(f"{k} {v:.0f}s" for k, v in timings.items()))

    client = MongoClient(LOCAL_MONGO)
    db = client[tag]
    series = {tuple(p) for p in score_store.config_series(base)}
    result = {"B": tmp / "B", "series": series, "direct": direct, "loaded": loaded,
              "config_A": configs["A"].read_text(), "config_snapshot": (tmp / "from_snapshot.yaml").read_text(),
              "scores": score_store.read_points(db),
              "alerts": pd.DataFrame(list(db.alerts.find({}, {"_id": 0}))),
              "batches": pd.DataFrame(list(db.batches.find({}, {"_id": 0}))),
              "day_docs": db[score_store.COLLECTION].count_documents({}),
              "day_bytes": db.command("collstats", score_store.COLLECTION)["size"]}
    yield result

    client.drop_database(tag)
    client.drop_database(f"{tag}d")
    for prefix in (f"{tag}:", f"{tag}d:"):
        for key in r.scan_iter(f"{prefix}*", count=10000):
            r.delete(key)
    admin = KafkaAdminClient(bootstrap_servers="localhost:9092")
    admin.delete_topics([f"{tag}.batches"])
    admin.close()


def test_live_scored_only_after_snapshot(run):
    expected = pd.date_range("2023-12-06", pd.Timestamp(END) + pd.Timedelta(days=1), freq="15min", inclusive="left")
    assert len(run["batches"]) == len(expected)
    assert pd.to_datetime(run["batches"]["time"]).min() == expected[0]


def test_snapshot_path_equals_direct_redis(run):
    assert run["loaded"], "the snapshot loaded nothing"
    assert set(run["loaded"]) == set(run["direct"]), (
        f"only direct: {sorted(set(run['direct']) - set(run['loaded']))[:5]}, "
        f"only snapshot: {sorted(set(run['loaded']) - set(run['direct']))[:5]}")
    different = [k for k in run["direct"] if run["direct"][k] != run["loaded"][k]]
    assert not different, f"{len(different)} keys differ, e.g. {different[:5]}"
    assert run["config_snapshot"] == run["config_A"]


def test_only_configured_series_stored(run):
    stored = set(map(tuple, run["scores"][["loc_variant", "signal"]].drop_duplicates().to_numpy()))
    assert stored == run["series"]
    print(f"\nday documents: {run['day_docs']}, {run['day_bytes'] / run['day_docs']:.0f} bytes each")


def test_all_scores_match_single_batch_run(run):
    reference = pd.read_parquet(run["B"] / "scores.parquet")
    keep = [tuple(p) in run["series"] for p in reference[["loc_variant", "signal"]].to_numpy()]
    reference = reference[keep]
    merged = reference.merge(run["scores"], on=[*KEYS, "time"], how="outer", suffixes=("_ref", "_warm"),
                             indicator=True)
    assert (merged["_merge"] == "both").all(), merged["_merge"].value_counts().to_dict()
    for column in ("n_events", "S_norm", "mu", "sigma", "z", "level_pct"):   # S itself is not stored
        a = merged[f"{column}_ref"].to_numpy(dtype=float)
        b = merged[f"{column}_warm"].to_numpy(dtype=float)
        bad = ~np.isclose(a, b, equal_nan=True, **TOL)
        assert not bad.any(), (f"{column}: {bad.sum()} of {len(a)} differ\n"
                               f"{merged.loc[bad, [*KEYS, 'time', f'{column}_ref', f'{column}_warm']].head(8)}")


def test_alerts_match_single_batch_run(run):
    reference = pd.read_csv(run["B"] / "alerts.csv", parse_dates=["time"])
    reference = reference[[tuple(p) in run["series"] for p in reference[["loc_variant", "signal"]].to_numpy()]]
    left = set(map(tuple, reference[[*KEYS, "time"]].astype(str).to_numpy()))
    right = set(map(tuple, run["alerts"][[*KEYS, "time"]].astype(str).to_numpy()))
    assert left == right, f"only reference: {sorted(left - right)[:5]}, only warm: {sorted(right - left)[:5]}"
    after = {a for a in left if a[3] >= "2023-12-06"}
    assert after, "the live part of the period should contain alerts"
