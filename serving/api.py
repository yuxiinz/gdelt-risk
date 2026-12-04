"""Serving layer: read-only API over the live state, plus the dashboard page.

Reads only what the pipeline already maintains:
  Redis    rank:z, rank:level, current:{loc}  current state of the primary series
           channel {prefix}alerts             new alerts, pushed to the browser (SSE)
  MongoDB  scores                             15-minute history per series
           alerts                             alerts with evidence
           batches                            per-batch processing log
  PortWatch daily traffic (validation data) from the slice for the traffic panel.

    .venv/bin/python -m uvicorn serving.api:app --port 8000
Settings come from environment variables: RISK_CONFIG, RISK_REDIS, RISK_REDIS_PREFIX,
RISK_MONGO, RISK_MONGO_DB, RISK_TRAFFIC.
"""

from __future__ import annotations

import asyncio
import math
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import redis
import redis.asyncio as aioredis
import yaml
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pymongo import MongoClient

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common import score_store  # noqa: E402
from common.config import load_config  # noqa: E402
from common.gdelt import config_streams  # noqa: E402

CONFIG = load_config(os.environ.get("RISK_CONFIG", ROOT / "slice_red_sea" / "config.yaml"))
REDIS_URL = os.environ.get("RISK_REDIS", "redis://localhost:6379/0")
PREFIX = os.environ.get("RISK_REDIS_PREFIX", "risk:")
DB = MongoClient(os.environ.get("RISK_MONGO", "mongodb://localhost:27017"))[os.environ.get("RISK_MONGO_DB", "gdelt_risk")]
TRAFFIC_PATH = Path(os.environ.get("RISK_TRAFFIC", ROOT / "slice_red_sea" / "data" / "portwatch_daily.parquet"))
R = redis.Redis.from_url(REDIS_URL, decode_responses=True)
PRIMARY = CONFIG.get("primary", {"loc_variant": "gazetteer", "signal": "incident"})
LOCATIONS = {loc["id"]: loc for loc in CONFIG["locations"]}
SERIES = score_store.config_series(CONFIG)

app = FastAPI(title="Supply chain risk API")
STATIC = Path(__file__).resolve().parent / "static"
app.mount("/static", StaticFiles(directory=STATIC), name="static")


def clean(value):
    """JSON-safe: NaN -> None, datetimes as UTC ISO strings."""
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(value, dict):
        return {k: clean(v) for k, v in value.items() if k != "_id"}
    if isinstance(value, list):
        return [clean(v) for v in value]
    return value


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/api/meta")
def meta():
    return {"locations": [{"id": k, "name": v["name"], "portwatch_id": v["portwatch_id"]} for k, v in LOCATIONS.items()],
            # only the configured series are stored; the dashboard offers these combinations
            "variants": list(dict.fromkeys(v for v, _ in SERIES)), "signals": list(dict.fromkeys(s for _, s in SERIES)),
            "series": [list(p) for p in SERIES],
            "primary": PRIMARY, "rules_version": CONFIG["rules"]["version"], "streams": config_streams(CONFIG),
            "alert_z": CONFIG["rules"]["alert_z"], "rearm_z": CONFIG["rules"]["alert_rearm_z"]}


@app.get("/api/status")
def status():
    """Latest scored batch and processing statistics over the last 96 batches."""
    recent = list(DB.batches.find({}, {"_id": 0}).sort("stamp", -1).limit(96))
    if not recent:
        return {"latest": None}
    ms = sorted(b["processing_ms"] for b in recent)
    return clean({"latest": recent[0]["time"], "scored_at": recent[0]["scored_at"],
                  "lag_seconds": recent[0]["lag_seconds"], "processing_ms_median": ms[len(ms) // 2],
                  "processing_ms_max": ms[-1], "batches_scored": DB.batches.estimated_document_count(),
                  "bootstrap_until": R.get(PREFIX + "bootstrap_until")})


@app.get("/api/ranking")
def ranking():
    """Current state of every location for the primary series, highest z first."""
    rows = []
    since = None
    for loc_id, loc in LOCATIONS.items():
        cur = R.hgetall(f"{PREFIX}current:{loc_id}")
        row = {"id": loc_id, "name": loc["name"], "z": None, "level_pct": None, "n_events": None, "time": None}
        if cur:
            row.update({"z": _num(cur.get("z")), "level_pct": _num(cur.get("level_pct")),
                        "n_events": int(float(cur.get("n_events", 0))), "time": cur.get("time")})
            since = since or datetime.fromisoformat(cur["time"])
        last = DB.alerts.find_one({"location_id": loc_id, **_primary()}, sort=[("time", -1)])
        row["last_alert"] = clean(last["time"]) if last else None
        row["alert_24h"] = bool(last and since and last["time"] > since - timedelta(hours=24))
        rows.append(row)
    rows.sort(key=lambda r: -(r["z"] if r["z"] is not None else -1e9))
    return rows


def _num(text):
    try:
        value = float(text)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(value) else value


def _primary():
    return {"loc_variant": PRIMARY["loc_variant"], "signal": PRIMARY["signal"]}


# Coarsest bucket first: the chart cannot show more points than it has pixels.
RESOLUTIONS = [(timedelta(days=730), "1D"), (timedelta(days=120), "6h"), (timedelta(days=30), "1h")]


def _window(days: int, start: str | None, end: str | None, last: datetime | None):
    """(start, end) of a request: start / end dates (YYYY-MM-DD, end inclusive) if given, else the
    last `days` days up to `last`; days = 0 means everything."""
    stop = datetime.fromisoformat(end) + timedelta(days=1) if end else None
    if start:
        return datetime.fromisoformat(start), stop
    if days == 0 or last is None:
        return None, stop
    return (stop or last) - timedelta(days=days), stop


@app.get("/api/series")
def series(location: str, variant: str | None = None, signal: str | None = None,
           days: int = Query(30, ge=0, le=36500, description="0 = all history"),
           start: str | None = Query(None, description="YYYY-MM-DD; overrides days"),
           end: str | None = Query(None, description="YYYY-MM-DD, inclusive")):
    """z, long-run level and S_norm for one series over a window. 15-minute values up to 30 days;
    longer windows are bucketed (maximum per hour, 6 hours or day) and say so in `resolution`."""
    if location not in LOCATIONS:
        raise HTTPException(404, "unknown location")
    query = {"location_id": location, "loc_variant": variant or PRIMARY["loc_variant"],
             "signal": signal or PRIMARY["signal"]}
    last = DB[score_store.COLLECTION].find_one(query, {"day": 1}, sort=[("day", -1)])
    if not last:
        return {"points": [], "resolution": "15min"}
    lo, hi = _window(days, start, end, last["day"] + timedelta(days=1))
    frame = score_store.read_points(DB, query, start=lo, end=hi)[["time", "z", "level_pct", "S_norm", "n_events"]]
    resolution = "15min"
    if len(frame):
        span = frame["time"].iloc[-1] - frame["time"].iloc[0]
        resolution = next((r for limit, r in RESOLUTIONS if span > limit), "15min")
        if resolution != "15min":
            frame = frame.set_index("time").resample(resolution).max().dropna(how="all").reset_index()
    return {"points": [clean(r) for r in frame.to_dict(orient="records")], "resolution": resolution}


@app.get("/api/traffic")
def traffic(location: str, days: int = Query(30, ge=0, le=36500), start: str | None = None, end: str | None = None):
    """PortWatch daily transits (ground truth) for the same window, with disruption days.
    Read from MongoDB `traffic` when the cluster published it there, else from RISK_TRAFFIC."""
    if location not in LOCATIONS:
        return {"points": []}
    docs = list(DB.traffic.find({"location_id": location}, {"_id": 0}))
    if docs:
        frame = pd.DataFrame(docs)
    elif TRAFFIC_PATH.exists():
        frame = pd.read_parquet(TRAFFIC_PATH)
        frame = frame[frame["location_id"] == location]
    else:
        return {"points": []}
    if frame.empty:
        return {"points": []}
    frame["date"] = pd.to_datetime(frame["date"])
    stop = pd.Timestamp(end).normalize() if end else frame["date"].max()
    if start:
        first = pd.Timestamp(start).normalize()
    else:
        first = frame["date"].min() if days == 0 else stop - pd.Timedelta(days=days) + pd.Timedelta(days=1)
    frame = frame[(frame["date"] >= first) & (frame["date"] <= stop)].sort_values("date")
    return {"points": [clean({"time": d.to_pydatetime(), "transits": float(n), "smooth": float(s),
                              "baseline": float(b), "disrupted": bool(x)})
                       for d, n, s, b, x in frame[["date", "n_total", "smooth", "baseline", "disrupted"]]
                       .itertuples(index=False)]}


@app.get("/api/alerts")
def alerts(location: str | None = None, variant: str | None = None, signal: str | None = None,
           limit: int = Query(20, ge=1, le=200)):
    query = {"loc_variant": variant or PRIMARY["loc_variant"], "signal": signal or PRIMARY["signal"]}
    if location:
        query["location_id"] = location
    return [clean(a) for a in DB.alerts.find(query).sort("time", -1).limit(limit)]


@app.get("/api/stream")
async def stream():
    """Server-sent events: one message per new alert, from the scorer's Redis channel."""
    async def events():
        client = aioredis.from_url(REDIS_URL, decode_responses=True)
        pubsub = client.pubsub()
        await pubsub.subscribe(PREFIX + "alerts")
        try:
            yield "event: hello\ndata: {}\n\n"
            while True:
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=15)
                if message:
                    yield f"event: alert\ndata: {message['data']}\n\n"
                else:
                    yield ": keep-alive\n\n"
                await asyncio.sleep(0.1)
        finally:
            await pubsub.unsubscribe()
            await client.aclose()
    return StreamingResponse(events(), media_type="text/event-stream")
