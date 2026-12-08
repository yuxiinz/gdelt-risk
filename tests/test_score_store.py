"""Day-document score store (common/score_store.py): what goes in comes out, point for point.

Needs a local MongoDB (`docker compose up -d mongo`); uses a throwaway database.
"""

from __future__ import annotations

import socket
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common import score_store  # noqa: E402

LOCAL_MONGO = "mongodb://localhost:27017"


def reachable(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("localhost", port)) == 0


pytestmark = pytest.mark.skipif(not reachable(27017), reason="needs a local MongoDB (docker compose up -d mongo)")


@pytest.fixture
def db():
    from pymongo import MongoClient
    client = MongoClient(LOCAL_MONGO)
    name = f"store{int(time.time() * 1000)}"
    yield client[name]
    client.drop_database(name)


def sample(days: int = 3) -> pd.DataFrame:
    rng = np.random.default_rng(7)
    times = pd.date_range("2024-01-01", periods=96 * days, freq="15min")
    rows = []
    for var, sig in (("gazetteer", "incident"), ("circle", "count")):
        s_norm = np.round(rng.gamma(1.0, 1.0, len(times)), 9)
        mu = np.where(times < pd.Timestamp("2024-01-02"), np.nan, 0.8 + 0.1 * times.day.to_numpy())
        rows.append(pd.DataFrame({"location_id": "suez", "loc_variant": var, "signal": sig, "time": times,
                                  "S_norm": s_norm, "mu": mu, "sigma": np.where(np.isnan(mu), np.nan, 0.69),
                                  "level_pct": np.where(np.isnan(mu), np.nan, rng.uniform(0, 100, len(times))),
                                  "n_events": rng.integers(0, 9, len(times))}))
    return pd.concat(rows, ignore_index=True)


def test_batch_roundtrip(db):
    frame = sample()
    assert score_store.replace_days(db, score_store.day_documents(frame)) == 2 * 3
    back = score_store.read_points(db)
    merged = frame.merge(back, on=["location_id", "loc_variant", "signal", "time"], suffixes=("", "_db"))
    assert len(merged) == len(frame) == len(back)
    for column in ("S_norm", "mu", "sigma", "level_pct", "n_events"):
        assert np.allclose(merged[column], merged[f"{column}_db"], rtol=0, atol=0, equal_nan=True), column
    z = (merged["S_norm"] - merged["mu"]) / merged["sigma"]
    assert np.allclose(z, merged["z"], rtol=0, atol=0, equal_nan=True)


def test_live_points_and_batch_replace(db):
    t0 = datetime(2024, 1, 1, 23, 30)
    for i, t in enumerate((t0, t0 + timedelta(minutes=15), t0 + timedelta(minutes=30))):   # crosses midnight
        db[score_store.COLLECTION].bulk_write(score_store.point_updates(
            "suez", "gazetteer", "incident", t, {"S_norm": 1.5 + i, "level_pct": float("nan"), "n_events": i},
            mu=float("nan"), sigma=None), ordered=True)
    back = score_store.read_points(db)
    assert list(back["time"]) == [pd.Timestamp(t0) + pd.Timedelta(minutes=15 * i) for i in range(3)]
    assert list(back["S_norm"]) == [1.5, 2.5, 3.5] and list(back["n_events"]) == [0, 1, 2]
    assert back["level_pct"].isna().all() and back["z"].isna().all()
    assert {d["source"] for d in db[score_store.COLLECTION].find()} == {"live"}

    frame = sample(days=1).query("loc_variant == 'gazetteer'")       # 2024-01-01 republished by the cluster
    score_store.replace_days(db, score_store.day_documents(frame))
    day1 = db[score_store.COLLECTION].find_one({"_id": "suez|gazetteer|incident|2024-01-01"})
    assert day1["source"] == "batch" and day1["S_norm"][95] == frame["S_norm"].iloc[95]
    history, times = score_store.read_history(db, "suez", "gazetteer", "incident", None, datetime(2024, 1, 2))
    assert len(history) == 96 and times[0] == np.datetime64("2024-01-01T00:00")


def test_config_series():
    assert len(score_store.config_series({})) == 12
    assert score_store.config_series({"series": [["gazetteer", "incident"]]}) == [("gazetteer", "incident")]
    with pytest.raises(ValueError):
        score_store.config_series({"series": [["gazetteer", "loudness"]]})
