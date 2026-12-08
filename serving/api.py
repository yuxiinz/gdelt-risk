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
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
import math
import os
import sys
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import redis
import redis.asyncio as aioredis
import requests
import yaml
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pymongo import MongoClient
from pymongo.errors import PyMongoError

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common import score_store, tasks  # noqa: E402
from common.config import load_config  # noqa: E402
from common.gdelt import EVENT_COLUMNS, STREAMS, config_streams, fetch_table  # noqa: E402
from common.score_store import DEFAULT_MONGO_DB, DEFAULT_PRIMARY, DEFAULT_REDIS_PREFIX  # noqa: E402
from slice_red_sea import score as slice_score  # noqa: E402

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


@app.get("/api/tasks")
def cluster_tasks(limit: int = Query(15, ge=1, le=100)):
    """Read-only view of the cluster task queue (common/tasks.py): recent tasks and the runner's
    last poll. Tasks are queued with dataproc/cluster_tasks.py, not through this API."""
    try:
        return {"runner": tasks.runner_status(DB), "tasks": tasks.recent(DB, limit)}
    except PyMongoError:
        return {"runner": None, "tasks": [], "error": "MongoDB unavailable"}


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


# Run directory of the live layer (same default and variable as live/run_live.sh): its archive holds
# every live batch unfiltered, so alert news can be explained without downloading from GDELT.
RUN_DIR = Path(os.environ.get("RISK_RUN", "live/run"))
RUN_DIR = RUN_DIR if RUN_DIR.is_absolute() else ROOT / RUN_DIR
NEWS_THREADS = int(os.environ.get("RISK_NEWS_THREADS", "8"))
NEWS_CACHE_SIZE = 256
_NEWS_CACHE: OrderedDict = OrderedDict()   # (location, variant, signal, time) -> recomputed evidence
_NEWS_LOCK = threading.Lock()
_THREAD_LOCAL = threading.local()


def _session() -> requests.Session:
    if not hasattr(_THREAD_LOCAL, "session"):
        _THREAD_LOCAL.session = requests.Session()
    return _THREAD_LOCAL.session


def _window_stamps(alert_dt: datetime, hours: float) -> list[str]:
    """The 15-minute batches of the alert's window (t - window, t]: the bins its score used."""
    end = alert_dt.replace(minute=alert_dt.minute - alert_dt.minute % 15, second=0, microsecond=0)
    n = int(hours * 4)
    return [(end - timedelta(minutes=15 * i)).strftime("%Y%m%d%H%M%S") for i in range(n - 1, -1, -1)]


def _load_window_events(stamps: list[str], streams: list[str]) -> tuple[pd.DataFrame, bool]:
    """Raw GDELT events of these batches: from the live archive where it has them, the rest
    downloaded from GDELT. Returns (events, complete); complete is False if a download failed.

    Pre-filtered `candidates/events` directories may omit locations added later, so they are
    used only as an offline fallback if neither the archive nor GDELT yields data."""
    if not stamps:
        return pd.DataFrame(), True
    lo_s, hi_s = stamps[0], stamps[-1]
    frames, local_stamps = [], set()
    archive = RUN_DIR / "archive" / "canonical" / "gdelt_events"
    if archive.exists() and any(archive.glob("stream=*")):
        try:
            df = pd.read_parquet(archive, filters=[("batch", ">=", lo_s), ("batch", "<=", hi_s), ("stream", "in", streams)])
        except (OSError, ValueError):   # e.g. a part file being written by the archiver
            df = pd.DataFrame()
        if len(df):
            frames.append(df)
            local_stamps.update((str(b), str(s)) for b, s in zip(df["batch"], df["stream"]))
    missing_jobs = [(st, stream) for st in stamps for stream in streams if (st, stream) not in local_stamps]
    complete = True
    if missing_jobs:
        def _dl(job):
            st, stream = job
            try:
                f = fetch_table(_session(), st, STREAMS[stream], "export", EVENT_COLUMNS)
            except Exception:  # noqa: BLE001 - fetch_table already retried
                return False
            return f.assign(batch=st, stream=stream) if f is not None and len(f) else None
        with ThreadPoolExecutor(max(1, min(NEWS_THREADS, len(missing_jobs)))) as pool:
            for part in pool.map(_dl, missing_jobs):
                if part is False:
                    complete = False
                elif part is not None:
                    frames.append(part)
    if not frames:
        cand_roots = [os.environ.get("RISK_DATA"), ROOT / "live" / "data" / "candidates" / "events",
                      ROOT / "slice_red_sea" / "data" / "candidates" / "events"]
        for base in [Path(r) for r in cand_roots if r]:
            cand = base / "candidates" / "events" if (base / "candidates" / "events").exists() else base
            if not cand.exists() or not any(cand.glob("stream=*")):
                continue
            try:
                df = pd.read_parquet(cand, filters=[("batch", ">=", lo_s), ("batch", "<=", hi_s), ("stream", "in", streams)])
            except (OSError, ValueError):
                continue
            if len(df):
                frames.append(df)
                break
    if not frames:
        return pd.DataFrame(), complete
    return pd.concat(frames, ignore_index=True), complete


def _extract_evidence_from_events(raw: pd.DataFrame, location: str, variant: str, signal: str) -> list[dict]:
    """Top units of the window from raw events, with the scorer's own event preparation, location
    variants and incident keys (slice_red_sea/score.py, checked against Spark by the tests).
    Approximate: article counts are GDELT NumMentions, not the scorer's new mention URLs."""
    if raw.empty:
        return []
    rules = CONFIG["rules"]
    events = slice_score.prepare_events(raw.assign(stream=raw["stream"].astype(str)), rules)
    tied = slice_score.assign_locations(events, {**CONFIG, "locations": [LOCATIONS[location]]})
    tied = tied[tied["loc_variant"] == variant]
    if tied.empty:
        return []
    tied = tied.assign(
        unit_key=slice_score.incident_key(tied, rules),
        nm=pd.to_numeric(tied["NumMentions"], errors="coerce").fillna(1).clip(lower=1),
        SOURCEURL=tied["SOURCEURL"].fillna("").astype(str)).sort_values(["nm", "added"], ascending=False)
    if signal == "count":
        urls = list(dict.fromkeys(u for u in tied["SOURCEURL"] if u))
        return [{"unit": "_", "contribution": float(len(urls)), "new_urls_24h": len(urls), "sample_urls": urls[:3]}]
    out = []
    for unit, g in tied.groupby("event_id" if signal == "event" else "unit_key"):
        nm = int(g["nm"].sum())
        weight = float(g.sort_values("added")["weight"].iloc[0])   # rules v2: the first event's weight
        out.append({"unit": str(unit), "contribution": round(weight * math.log1p(nm), 3), "new_urls_24h": nm,
                    "sample_urls": list(dict.fromkeys(u for u in g["SOURCEURL"] if u))[:3]})
    out.sort(key=lambda d: (-d["contribution"], -d["new_urls_24h"], d["unit"]))
    return out[:5]


def _window_evidence(location: str, variant: str, signal: str, alert_dt: datetime) -> list[dict]:
    """Recomputed evidence for the alert window, cached in memory (also when empty) so a repeated
    click does not download the window again; not cached when a download failed."""
    key = (location, variant, signal, alert_dt)
    with _NEWS_LOCK:
        if key in _NEWS_CACHE:
            _NEWS_CACHE.move_to_end(key)
            return _NEWS_CACHE[key]
    raw, complete = _load_window_events(_window_stamps(alert_dt, CONFIG["rules"]["window_hours"]),
                                        config_streams(CONFIG))
    found = _extract_evidence_from_events(raw, location, variant, signal)
    if complete:
        with _NEWS_LOCK:
            _NEWS_CACHE[key] = found
            while len(_NEWS_CACHE) > NEWS_CACHE_SIZE:
                _NEWS_CACHE.popitem(last=False)
    return found


def _with_urls(stored: list[dict], found: list[dict]) -> list[dict]:
    """The scorer's evidence unchanged, with sample URLs filled in from the recomputed units
    (incident ids match on the part before '#seq', events on the id, count on '_')."""
    urls = {}
    for e in found:
        urls.setdefault(str(e["unit"]).split("#")[0], e.get("sample_urls") or [])
    return [e if e.get("sample_urls") else {**e, "sample_urls": urls.get(str(e.get("unit", "")).split("#")[0], [])[:3]}
            for e in stored]


@app.get("/api/alert_news")
def alert_news(location: str, time: str, variant: str | None = None, signal: str | None = None):
    """News links for a historical or live alert. The stored evidence (the scorer's contributions)
    is never replaced: only its missing sample URLs are filled in from the alert's own window.
    An alert without stored evidence gets recomputed evidence, marked approximate and not stored."""
    if location not in LOCATIONS:
        raise HTTPException(404, "unknown location")
    var = variant or PRIMARY["loc_variant"]
    sig = signal or PRIMARY["signal"]
    try:
        alert_dt = datetime.fromisoformat(time.replace("Z", "+00:00"))
        if alert_dt.tzinfo is not None:
            alert_dt = alert_dt.astimezone(timezone.utc).replace(tzinfo=None)
    except ValueError as err:
        raise HTTPException(400, f"invalid time: {err}") from err

    doc = DB.alerts.find_one({"location_id": location, "loc_variant": var, "signal": sig, "time": alert_dt})
    stored = (doc or {}).get("evidence") or []
    if stored and any(e.get("sample_urls") for e in stored):
        return {"evidence": clean(stored), "cached": True}
    found = _window_evidence(location, var, sig, alert_dt)
    if not stored:
        return {"evidence": clean(found), "cached": False, "approximate": True}
    filled = _with_urls(stored, found)
    if any(e.get("sample_urls") for e in filled):
        try:   # only if the evidence is still the one read above (a republish may have replaced it)
            DB.alerts.update_one({"_id": doc["_id"], "evidence": stored}, {"$set": {"evidence": filled}})
        except PyMongoError:
            pass
    return {"evidence": clean(filled), "cached": False}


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
