"""MongoDB score store: one document per series per UTC day, 96 slots of 15 minutes.

Why day documents: one document per 15-minute point costs about 220 bytes, mostly repeated
field names and keys (8 MB per series-year). Packing a day into arrays brings that to about
1.1 MB per series-year, so ten locations x five years x four series fit an Atlas free tier
(512 MB). Writes are still per 15 minutes: the live scorer sets one slot.

    _id        "{location_id}|{loc_variant}|{signal}|{YYYY-MM-DD}"
    location_id, loc_variant, signal, day (UTC midnight)
    mu, sigma  that day's baseline (None during warm-up)
    S_norm, level_pct, n_events   arrays of 96 (None = not scored yet)
    source     "batch" (published by the cluster) or "live" (written by the live scorer);
               a later batch publish replaces live documents with complete data

z is not stored: it is (S_norm - mu) / sigma, exactly as batch and live compute it.
S (before global normalisation) stays in HDFS; nothing downstream of the scorer reads it.
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta
from typing import Iterable, Iterator

import numpy as np
import pandas as pd

COLLECTION = "scores_day"
SLOTS = 96
BIN_SECONDS = 15 * 60
WINDOW_BINS = 96
GC_SECONDS = 40 * 86400
FIELDS = ("S_norm", "level_pct", "n_events")
VARIANTS = ("circle", "gazetteer", "region", "region+country")
SIGNALS = ("incident", "event", "count")
DEFAULT_PRIMARY = {"loc_variant": "gazetteer", "signal": "incident"}
DEFAULT_MONGO_DB = "gdelt_risk"
DEFAULT_REDIS_PREFIX = "risk:"
DEFAULT_TOPIC_PREFIX = "gdelt"


def config_series(config: dict) -> list[tuple[str, str]]:
    """(loc_variant, signal) pairs scored live and stored in MongoDB: config key `series`,
    default every variant x signal. The others are computed by the batch job only (HDFS)."""
    chosen = [tuple(s) for s in config.get("series", [[v, s] for v in VARIANTS for s in SIGNALS])]
    bad = [s for s in chosen if s[0] not in VARIANTS or s[1] not in SIGNALS]
    if bad or not chosen:
        raise ValueError(f"series must be [variant, signal] pairs from {VARIANTS} x {SIGNALS}, got {bad or chosen}")
    return chosen


def doc_id(location_id: str, loc_variant: str, signal: str, day: datetime) -> str:
    return f"{location_id}|{loc_variant}|{signal}|{day:%Y-%m-%d}"


def ensure_indexes(db) -> None:
    db[COLLECTION].create_index([("location_id", 1), ("loc_variant", 1), ("signal", 1), ("day", 1)])


def _value(v):
    """NaN / None -> None (BSON null); numpy scalars -> Python numbers."""
    if v is None:
        return None
    if isinstance(v, (int, np.integer)):
        return int(v)
    v = float(v)
    return None if math.isnan(v) else v


def publish_traffic(path: str, db) -> int:
    """PortWatch daily transits and disruption flags, one document per location and day (tiny)."""
    from pymongo import ReplaceOne
    frame = pd.read_parquet(path)
    ops = []
    for row in frame[["location_id", "date", "n_total", "smooth", "baseline", "disrupted"]].itertuples(index=False):
        date = pd.Timestamp(row.date).to_pydatetime()
        doc = {"location_id": row.location_id, "date": date, "n_total": _value(row.n_total),
               "smooth": _value(row.smooth), "baseline": _value(row.baseline),
               "disrupted": bool(row.disrupted)}
        ops.append(ReplaceOne({"_id": f"{row.location_id}|{date:%Y-%m-%d}"}, doc, upsert=True))
    if ops:
        db.traffic.bulk_write(ops, ordered=False)
    db.traffic.create_index([("location_id", 1), ("date", 1)])
    return len(ops)


def day_documents(frame: pd.DataFrame, source: str = "batch") -> Iterator[dict]:
    """Pack 15-minute rows (location_id, loc_variant, signal, time, S_norm, level_pct, n_events,
    mu, sigma) into day documents."""
    frame = frame.assign(day=frame["time"].dt.normalize())
    for (loc, var, sig, day), g in frame.groupby(["location_id", "loc_variant", "signal", "day"], sort=True):
        slots = ((g["time"] - day) // pd.Timedelta(minutes=15)).astype(int).to_numpy()
        doc = {"_id": doc_id(loc, var, sig, day), "location_id": loc, "loc_variant": var, "signal": sig,
               "day": day.to_pydatetime(), "source": source,
               "mu": _value(g["mu"].dropna().iloc[0]) if g["mu"].notna().any() else None,
               "sigma": _value(g["sigma"].dropna().iloc[0]) if g["sigma"].notna().any() else None}
        for field in FIELDS:
            values = [None] * SLOTS
            for slot, v in zip(slots, g[field].to_numpy()):
                values[slot] = _value(v)
            doc[field] = values
        yield doc


def replace_days(db, docs: Iterable[dict], batch_size: int = 500) -> int:
    """Upsert whole day documents (batch publish). Returns the number written."""
    from pymongo import ReplaceOne
    ops, n = [], 0
    for doc in docs:
        ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        if len(ops) == batch_size:
            db[COLLECTION].bulk_write(ops, ordered=False)
            n += len(ops)
            ops = []
    if ops:
        db[COLLECTION].bulk_write(ops, ordered=False)
        n += len(ops)
    return n


def point_updates(location_id: str, loc_variant: str, signal: str, t: datetime, values: dict,
                  mu, sigma) -> list:
    """Two updates that write one 15-minute point (live scorer): create the day document with
    empty arrays if needed, then set the slot. Must run in order (bulk_write ordered=True)."""
    from pymongo import UpdateOne
    day = t.replace(hour=0, minute=0, second=0, microsecond=0)
    slot = int((t - day) // timedelta(minutes=15))
    key = {"_id": doc_id(location_id, loc_variant, signal, day)}
    empty = {"location_id": location_id, "loc_variant": loc_variant, "signal": signal, "day": day,
             **{field: [None] * SLOTS for field in FIELDS}}
    point = {f"{field}.{slot}": _value(values[field]) for field in FIELDS}
    return [UpdateOne(key, {"$setOnInsert": empty}, upsert=True),
            UpdateOne(key, {"$set": {**point, "mu": _value(mu), "sigma": _value(sigma), "source": "live"}})]


def _flatten(docs: Iterable[dict], fields: tuple[str, ...]) -> pd.DataFrame:
    rows = []
    for d in docs:
        for slot in range(SLOTS):
            if d["S_norm"][slot] is None:
                continue
            rows.append({"location_id": d["location_id"], "loc_variant": d["loc_variant"], "signal": d["signal"],
                         "time": d["day"] + timedelta(minutes=15 * slot), "mu": d.get("mu"), "sigma": d.get("sigma"),
                         **{f: d[f][slot] for f in fields}})
    columns = ["location_id", "loc_variant", "signal", "time", "mu", "sigma", *fields]
    frame = pd.DataFrame(rows, columns=columns)
    for column in ("mu", "sigma", *fields):
        frame[column] = pd.to_numeric(frame[column], errors="coerce").astype(float)
    return frame


def read_points(db, query: dict | None = None, start: datetime | None = None,
                end: datetime | None = None) -> pd.DataFrame:
    """Unpack day documents into one row per scored 15-minute point, with z derived.
    `start` / `end` bound the point times (inclusive / exclusive)."""
    query = dict(query or {})
    if start is not None or end is not None:
        query["day"] = {}
        if start is not None:
            query["day"]["$gte"] = start.replace(hour=0, minute=0, second=0, microsecond=0)
        if end is not None:
            query["day"]["$lt"] = end
    frame = _flatten(db[COLLECTION].find(query).sort([("day", 1)]), FIELDS)
    if start is not None:
        frame = frame[frame["time"] >= start]
    if end is not None:
        frame = frame[frame["time"] < end]
    frame = frame.sort_values(["location_id", "loc_variant", "signal", "time"]).reset_index(drop=True)
    frame["z"] = (frame["S_norm"] - frame["mu"]) / frame["sigma"]
    frame["n_events"] = frame["n_events"].fillna(0).astype(int)
    return frame


def read_history(db, location_id: str, loc_variant: str, signal: str, since: datetime | None,
                 until: datetime) -> tuple[np.ndarray, np.ndarray]:
    """S_norm values and times of whole days in [since, until), for the live baseline."""
    query = {"location_id": location_id, "loc_variant": loc_variant, "signal": signal, "day": {"$lt": until}}
    if since is not None:
        query["day"]["$gte"] = since.replace(hour=0, minute=0, second=0, microsecond=0)
    frame = _flatten(db[COLLECTION].find(query, {"location_id": 1, "loc_variant": 1, "signal": 1, "day": 1,
                                                 "S_norm": 1}).sort([("day", 1)]), ("S_norm",))
    return frame["S_norm"].to_numpy(dtype=float), frame["time"].to_numpy(dtype="datetime64[ns]")


def alert_id(alert: dict) -> str:
    """Deterministic alert key, so a replay or a batch republish upserts instead of duplicating."""
    t = alert["time"]
    t = t.isoformat() if hasattr(t, "isoformat") else str(t)
    return f"{alert['location_id']}|{alert['loc_variant']}|{alert['signal']}|{t}"


def latest_point(db, location_id: str, loc_variant: str, signal: str) -> dict | None:
    """Most recent scored 15-minute point from MongoDB (fallback when Redis has no live state)."""
    query = {"location_id": location_id, "loc_variant": loc_variant, "signal": signal}
    for doc in db[COLLECTION].find(query).sort([("day", -1)]).limit(14):
        mu, sigma = doc.get("mu"), doc.get("sigma")
        for slot in range(SLOTS - 1, -1, -1):
            s_norm = doc["S_norm"][slot]
            if s_norm is None:
                continue
            z = ((s_norm - mu) / sigma) if (mu is not None and sigma) else None
            n_ev = doc["n_events"][slot]
            return {
                "time": (doc["day"] + timedelta(minutes=15 * slot)).isoformat(),
                "z": z,
                "level_pct": doc["level_pct"][slot],
                "n_events": int(n_ev) if n_ev is not None else 0,
                "S_norm": s_norm,
            }
    return None
