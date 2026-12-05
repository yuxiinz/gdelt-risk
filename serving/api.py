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
from datetime import datetime, timedelta, timezone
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
from common.score_store import DEFAULT_MONGO_DB, DEFAULT_PRIMARY, DEFAULT_REDIS_PREFIX  # noqa: E402

CONFIG = load_config(os.environ.get("RISK_CONFIG", ROOT / "slice_red_sea" / "config.yaml"))
REDIS_URL = os.environ.get("RISK_REDIS", "redis://localhost:6379/0")
PREFIX = os.environ.get("RISK_REDIS_PREFIX", DEFAULT_REDIS_PREFIX)
DB = MongoClient(os.environ.get("RISK_MONGO", "mongodb://localhost:27017"))[os.environ.get("RISK_MONGO_DB", DEFAULT_MONGO_DB)]
TRAFFIC_PATH = Path(os.environ.get("RISK_TRAFFIC", ROOT / "slice_red_sea" / "data" / "portwatch_daily.parquet"))
R = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=1.0, socket_timeout=1.0)
PRIMARY = CONFIG.get("primary", DEFAULT_PRIMARY)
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
    default_smooth = CONFIG["disruption"]["smooth_days"]
    return {"locations": [{"id": k, "name": v["name"], "portwatch_id": v["portwatch_id"],
                           "lat": float(v["lat"]), "lon": float(v["lon"]), "radius_km": float(v["radius_km"]),
                           "region_bbox": v.get("region_bbox"),
                           "kind": "port" if v["portwatch_id"].startswith("port") else "chokepoint",
                           "smooth_days": v.get("disruption", {}).get("smooth_days", default_smooth)}
                          for k, v in LOCATIONS.items()],
            # only the configured series are stored; the dashboard offers these combinations
            "variants": list(dict.fromkeys(v for v, _ in SERIES)), "signals": list(dict.fromkeys(s for _, s in SERIES)),
            "series": [list(p) for p in SERIES],
            "primary": PRIMARY, "rules_version": CONFIG["rules"]["version"], "streams": config_streams(CONFIG),
            "alert_z": CONFIG["rules"]["alert_z"], "rearm_z": CONFIG["rules"]["alert_rearm_z"]}


def _redis_get(key: str):
    try:
        return R.get(key)
    except redis.RedisError:
        return None


def _redis_hgetall(key: str) -> dict:
    try:
        return R.hgetall(key)
    except redis.RedisError:
        return {}


def _age_seconds(ts) -> int | None:
    if ts is None:
        return None
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if ts.tzinfo is not None:
        ts = ts.astimezone(timezone.utc).replace(tzinfo=None)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    return max(0, int((now - ts).total_seconds()))


@app.get("/api/status")
def status():
    """Latest scored batch and processing statistics over the last 96 batches."""
    recent = list(DB.batches.find({}, {"_id": 0}).sort("stamp", -1).limit(96))
    if not recent:
        latest = None
        for loc_id in LOCATIONS:
            pt = score_store.latest_point(DB, loc_id, PRIMARY["loc_variant"], PRIMARY["signal"])
            if pt and (latest is None or pt["time"] > latest):
                latest = pt["time"]
        return clean({"latest": latest, "age_seconds": _age_seconds(latest)}) if latest else {"latest": None}
    ms = sorted(b["processing_ms"] for b in recent)
    latest_time = recent[0]["time"]
    age_s = _age_seconds(recent[0].get("scored_at") or latest_time)
    return clean({"latest": latest_time, "scored_at": recent[0]["scored_at"],
                  "lag_seconds": recent[0]["lag_seconds"], "batch_lag_seconds": recent[0]["lag_seconds"],
                  "age_seconds": age_s, "processing_ms_median": ms[len(ms) // 2],
                  "processing_ms_max": ms[-1], "batches_scored": DB.batches.estimated_document_count(),
                  "bootstrap_until": _redis_get(PREFIX + "bootstrap_until")})


@app.get("/api/ranking")
def ranking():
    """Current state of every location for the primary series, highest z first.
    Uses Redis hot state when available, falling back to the latest MongoDB scores_day slot."""
    rows = []
    for loc_id, loc in LOCATIONS.items():
        cur = _redis_hgetall(f"{PREFIX}current:{loc_id}")
        if not cur:
            cur = score_store.latest_point(DB, loc_id, PRIMARY["loc_variant"], PRIMARY["signal"]) or {}
        row = {"id": loc_id, "name": loc["name"], "z": None, "level_pct": None, "n_events": None, "time": None}
        loc_since = None
        if cur:
            row.update({"z": _num(cur.get("z")), "level_pct": _num(cur.get("level_pct")),
                        "n_events": int(_num(cur.get("n_events")) or 0), "time": cur.get("time")})
            if cur.get("time"):
                loc_since = datetime.fromisoformat(str(cur["time"]).replace("Z", "+00:00"))
                if loc_since.tzinfo is not None:
                    loc_since = loc_since.astimezone(timezone.utc).replace(tzinfo=None)
        last = DB.alerts.find_one({"location_id": loc_id, **_primary()}, sort=[("time", -1)])
        row["last_alert"] = clean(last["time"]) if last else None
        row["alert_24h"] = bool(last and loc_since and last["time"] > loc_since - timedelta(hours=24))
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
    try:
        stop = datetime.fromisoformat(end) + timedelta(days=1) if end else None
        if start:
            return datetime.fromisoformat(start), stop
    except ValueError as err:
        raise HTTPException(400, f"invalid date: {err}") from err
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
    latest_point = None
    if len(frame):
        latest_point = clean(frame.iloc[-1].to_dict())
        span = frame["time"].iloc[-1] - frame["time"].iloc[0]
        resolution = next((r for limit, r in RESOLUTIONS if span > limit), "15min")
        if resolution != "15min":
            frame = frame.set_index("time").resample(resolution).max().dropna(how="all").reset_index()
    return {"points": [clean(r) for r in frame.to_dict(orient="records")], "resolution": resolution,
            "latest": latest_point}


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
    return {"points": [clean({"time": d.to_pydatetime(), "transits": _num(n), "smooth": _num(s),
                              "baseline": _num(b), "disrupted": bool(x)})
                       for d, n, s, b, x in frame[["date", "n_total", "smooth", "baseline", "disrupted"]]
                       .itertuples(index=False)]}


@app.get("/api/alerts")
def alerts(location: str | None = None, variant: str | None = None, signal: str | None = None,
           days: int = Query(0, ge=0, le=36500, description="0 = all history"),
           start: str | None = Query(None, description="YYYY-MM-DD; overrides days"),
           end: str | None = Query(None, description="YYYY-MM-DD, inclusive"),
           limit: int = Query(200, ge=1, le=2000)):
    query: dict = {"loc_variant": variant or PRIMARY["loc_variant"], "signal": signal or PRIMARY["signal"]}
    if location:
        query["location_id"] = location
    if days or start or end:
        last_t = None
        if days and not end and not start:
            score_q = {k: query[k] for k in ("location_id", "loc_variant", "signal") if k in query}
            last_score = DB[score_store.COLLECTION].find_one(score_q, {"day": 1}, sort=[("day", -1)])
            if last_score:
                last_t = last_score["day"] + timedelta(days=1)
        lo, hi = _window(days, start, end, last_t)
        if lo is not None or hi is not None:
            query["time"] = {}
            if lo is not None:
                query["time"]["$gte"] = lo
            if hi is not None:
                query["time"]["$lt"] = hi
    return [clean(a) for a in DB.alerts.find(query).sort("time", -1).limit(limit)]


@app.get("/api/stream")
async def stream():
    """Server-sent events: one message per new alert, from the scorer's Redis channel."""
    async def events():
        client = aioredis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=1.0)
        pubsub = client.pubsub()
        try:
            await pubsub.subscribe(PREFIX + "alerts")
            yield "event: hello\ndata: {}\n\n"
            while True:
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=15)
                if message:
                    yield f"event: alert\ndata: {message['data']}\n\n"
                else:
                    yield ": keep-alive\n\n"
                await asyncio.sleep(0.1)
        except Exception:
            yield ": stream unavailable (redis offline)\n\n"
        finally:
            try:
                await pubsub.unsubscribe()
            except Exception:
                pass
            await client.aclose()
    return StreamingResponse(events(), media_type="text/event-stream")
