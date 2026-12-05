"""Warm start: turn batch output into the live scorer's state, as of the end of the batch period.

Without this the live path starts cold and has no baseline for 28 days. With it,
`stream/scorer.py` continues from the next 15-minute batch as if it had been running
since period.start. tests/test_warm_start.py checks that batch + bootstrap + live
gives exactly the results of one batch run over the whole period.

What is written (T = end of period, H = url_dedupe_days, R = event_registry_days):

  Redis (same keys as stream/state.py), either directly (--target redis, a reachable Redis)
  or as a snapshot in MongoDB (--target snapshot) that live/load_snapshot.py replays into
  the PC's Redis; see stream/snapshot.py
    ev:{event_id}       registry of tied events added in the last R days
    inc:{key}           chaining state from the last event of EVERY incident key (so new
                        incident numbers never collide with old ones)
    incurl:{incident}   up to 5 most recent source URLs per registered incident
    seen:...            last sighting bin of each (unit, URL) seen in the last H days
    win:...:{bin}, w:   new-sighting counts and unit weights for the last 24 h
    evbin:...:{bin}     events with a mention in each of the last 96 bins
    global, global_rolling   global events per bin for the whole period
    armed               alert hysteresis state at T
    bootstrap_until     last batch stamp covered; the scorer skips anything up to it
  MongoDB
    scores_day          full history of the configured series (common/score_store.py)
    alerts              all alerts of the configured series, keyed so a republish upserts

Only the configured series (config key `series`, default all) are written. Every write
happens on the driver, never on the executors: on Dataproc the driver runs on the master
node, whose address is the only one Atlas has to allow.

    .venv/bin/python batch/bootstrap_live.py --config slice_red_sea/config.yaml \\
        --batch-out slice_red_sea/data/spark --mentions slice_red_sea/data/candidates/mentions \\
        --counts slice_red_sea/data/counts/events [--target snapshot --mongo mongodb+srv://...]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import threading
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import yaml
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from batch.score_spark import BIN_SECONDS, build_session, new_sightings  # noqa: E402
from common import score_store  # noqa: E402
from common.config import load_config  # noqa: E402
from common.gdelt import config_streams  # noqa: E402
from common.score_store import DEFAULT_MONGO_DB, DEFAULT_PRIMARY, DEFAULT_REDIS_PREFIX, GC_SECONDS, SIGNALS, VARIANTS  # noqa: E402
from common.scoring import alert_step  # noqa: E402
from stream import snapshot  # noqa: E402
from stream.snapshot import RedisSink, SnapshotSink  # noqa: E402


def epoch(t: datetime) -> int:
    return int((t - datetime(1970, 1, 1)).total_seconds())


def emit(frame, sink, kind: str, ttl: int | None = GC_SECONDS) -> None:
    """Send rows of (key, value) / (key, field, value) / (key, members) to the sink, on the driver."""
    for row in frame.toLocalIterator():
        if kind == "set":
            sink.add("set", row["key"], row["value"], ttl)
        elif kind == "hset":
            sink.add("hset", row["key"], {row["field"]: row["value"]}, ttl)
        else:   # sadd / rpush
            sink.add(kind, row["key"], list(row["members"]), ttl)
    sink.flush()


def publish_scores(scores, db, series: list[tuple[str, str]], publish_id: str | None = None) -> int:
    """Pack the batch scores of the configured series into day documents and upsert them."""
    allowed = F.lit(False)
    for var, sig in series:
        allowed = allowed | ((F.col("loc_variant") == var) & (F.col("signal") == sig))
    day_epoch = F.col("time_epoch") - F.col("time_epoch") % 86400
    days = (scores.where(allowed)
            .withColumn("day_epoch", day_epoch)
            .withColumn("slot", ((F.col("time_epoch") - F.col("day_epoch")) / BIN_SECONDS).cast("int"))
            .groupBy("location_id", "loc_variant", "signal", "day_epoch")
            .agg(F.first("mu", ignorenulls=True).alias("mu"), F.first("sigma", ignorenulls=True).alias("sigma"),
                 F.collect_list(F.struct("slot", "S_norm", "level_pct", "n_events")).alias("points")))

    def docs():
        for row in days.toLocalIterator():
            day = datetime(1970, 1, 1) + timedelta(seconds=row["day_epoch"])
            doc = {"_id": score_store.doc_id(row["location_id"], row["loc_variant"], row["signal"], day),
                   "location_id": row["location_id"], "loc_variant": row["loc_variant"], "signal": row["signal"],
                   "day": day, "source": "batch", "mu": score_store._value(row["mu"]),
                   "sigma": score_store._value(row["sigma"])}
            if publish_id is not None:
                doc["publish_id"] = publish_id
            arrays = {f: [None] * score_store.SLOTS for f in score_store.FIELDS}
            for point in row["points"]:
                for f in score_store.FIELDS:
                    arrays[f][point["slot"]] = score_store._value(point[f])
            yield {**doc, **arrays}
    score_store.ensure_indexes(db)
    return score_store.replace_days(db, docs())


def build_alert_evidence(spark, target_alerts, tied, mentions_path: str, streams: list[str],
                         origin: datetime, rules: dict) -> dict[tuple[str, str, str, int], list[dict]]:
    """Compute top-5 contributing units and sample news URLs for historical batch alerts."""
    alert_rows = target_alerts.select("location_id", "loc_variant", "signal", "time_epoch").collect()
    if not alert_rows:
        return {}
    origin_epoch = epoch(origin)
    window_bins = int(rules["window_hours"] * 3600 // BIN_SECONDS)
    horizon = rules["url_dedupe_days"] * 96
    registry_s = rules["event_registry_days"] * 86400
    window_s = window_bins * BIN_SECONDS
    min_ep = min(int(r.time_epoch) for r in alert_rows)
    max_ep = max(int(r.time_epoch) for r in alert_rows)
    ev_lo_dt = max(origin, datetime.fromtimestamp(min_ep, timezone.utc).replace(tzinfo=None)
                   - timedelta(minutes=15 * (horizon + window_bins)) - timedelta(days=1))
    ev_hi_dt = datetime.fromtimestamp(max_ep, timezone.utc).replace(tzinfo=None) + timedelta(minutes=15)
    loc_ids = sorted({r.location_id for r in alert_rows})
    loc_vars = sorted({r.loc_variant for r in alert_rows})
    tied_sub = tied.where(F.col("location_id").isin(*loc_ids) & F.col("loc_variant").isin(*loc_vars))
    age = F.col("available") - F.col("added_epoch")
    src_url = F.col("SOURCEURL") if "SOURCEURL" in tied_sub.columns else F.lit("")
    m_ev = (spark.read.parquet(mentions_path)
            .where((F.col("batch") >= ev_lo_dt.strftime("%Y%m%d%H%M%S"))
                   & (F.col("batch") < ev_hi_dt.strftime("%Y%m%d%H%M%S"))
                   & F.col("stream").isin(*streams)
                   & (F.col("batch") >= origin.strftime("%Y%m%d%H%M%S")))
            .select(F.col("GLOBALEVENTID").cast("long").alias("event_id"),
                    F.col("MentionIdentifier").alias("url"),
                    F.to_timestamp("batch", "yyyyMMddHHmmss").cast("long").alias("available"))
            .join(tied_sub.select("event_id", "location_id", "loc_variant", "incident",
                                  "weight", "incident_weight", "added_epoch", src_url.alias("_src_url")), "event_id")
            .where((age >= 0) & (age <= registry_s))
            .withColumn("bin", F.floor((F.col("available") - origin_epoch) / BIN_SECONDS))
            .withColumn("_", F.lit("_"))
            .withColumn("url", F.when(F.col("url").isNotNull() & (F.col("url") != ""), F.col("url"))
                                .otherwise(F.col("_src_url")))
            .cache())
    evidence_map: dict[tuple[str, str, str, int], list[dict]] = {}
    for sig, unit, weight_col in (("incident", "incident", "incident_weight"),
                                  ("event", "event_id", "weight"), ("count", "_", None)):
        sig_rows = [(r.location_id, r.loc_variant, int(r.time_epoch)) for r in alert_rows if r.signal == sig]
        if not sig_rows:
            continue
        sig_alerts = spark.createDataFrame(sig_rows, "location_id string, loc_variant string, alert_epoch long")
        fresh = new_sightings(m_ev, [unit], horizon).withColumn(
            "bin_epoch", F.lit(origin_epoch) + F.col("bin") * BIN_SECONDS
        )
        in_win = (fresh.join(F.broadcast(sig_alerts), ["location_id", "loc_variant"])
                  .where((F.col("bin_epoch") > F.col("alert_epoch") - window_s)
                         & (F.col("bin_epoch") <= F.col("alert_epoch"))))
        agg = in_win.groupBy("location_id", "loc_variant", "alert_epoch", unit).agg(
            F.count("*").alias("new_urls_24h"),
            F.slice(F.array_distinct(F.collect_list(F.when(F.col("url") != "", F.col("url")))), 1, 3)
            .alias("sample_urls"),
        )
        if weight_col:
            weights = m_ev.groupBy("location_id", "loc_variant", unit).agg(F.max(weight_col).alias("w"))
            agg = agg.join(weights, ["location_id", "loc_variant", unit]).withColumn(
                "contribution", F.col("w") * F.log1p(F.col("new_urls_24h"))
            )
        else:
            agg = agg.withColumn("contribution", F.col("new_urls_24h").cast("double"))
        rank_w = Window.partitionBy("location_id", "loc_variant", "alert_epoch").orderBy(
            F.desc("contribution"), F.desc("new_urls_24h"), F.asc(F.col(unit).cast("string"))
        )
        top = agg.withColumn("_rn", F.row_number().over(rank_w)).where(F.col("_rn") <= 5).collect()
        for row in top:
            key = (row["location_id"], row["loc_variant"], sig, int(row["alert_epoch"]))
            evidence_map.setdefault(key, []).append({
                "unit": str(row[unit]),
                "contribution": round(float(row["contribution"]), 3),
                "new_urls_24h": int(row["new_urls_24h"]),
                "sample_urls": [u for u in (row["sample_urls"] or ()) if u][:3],
            })
    m_ev.unpersist()
    return evidence_map


def publish_alerts(alerts, db, version: str, location_ids: list[str], series: list[tuple[str, str]],
                   since_dt: datetime, end_dt: datetime, publish_id: str | None = None,
                   evidence_map: dict[tuple[str, str, str, int], list[dict]] | None = None) -> int:
    """Upsert current alerts in [since_dt, end_dt) and retract any stale ones in that same scope."""
    from pymongo import ReplaceOne
    ops, keep_ids = [], set()
    for row in alerts.toLocalIterator():
        doc = row.asDict()
        epoch_s = int(doc.pop("time_epoch"))
        doc["time"] = datetime(1970, 1, 1) + timedelta(seconds=epoch_s)
        doc.update(rules_version=version, source="batch")
        if publish_id is not None:
            doc["publish_id"] = publish_id
        ev = (evidence_map or {}).get((doc["location_id"], doc["loc_variant"], doc["signal"], epoch_s))
        if ev:
            doc["evidence"] = ev
        doc["_id"] = score_store.alert_id(doc)
        keep_ids.add(doc["_id"])
        ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
    if ops:
        db.alerts.bulk_write(ops, ordered=False)
    series_filter = [{"loc_variant": var, "signal": sig} for var, sig in series]
    if location_ids and series_filter:
        stale_query = {
            "location_id": {"$in": location_ids},
            "$or": series_filter,
            "time": {"$gte": since_dt, "$lt": end_dt},
        }
        if keep_ids:
            stale_query["_id"] = {"$nin": list(keep_ids)}
        db.alerts.delete_many(stale_query)
    db.alerts.create_index([("time", 1)])
    return len(ops)


def publish_traffic(path: str, db) -> int:
    """PortWatch daily transits and disruption flags, one document per location and day (tiny)."""
    from pymongo import ReplaceOne
    frame = pd.read_parquet(path)
    ops = []
    for row in frame[["location_id", "date", "n_total", "smooth", "baseline", "disrupted"]].itertuples(index=False):
        date = pd.Timestamp(row.date).to_pydatetime()
        doc = {"location_id": row.location_id, "date": date, "n_total": score_store._value(row.n_total),
               "smooth": score_store._value(row.smooth), "baseline": score_store._value(row.baseline),
               "disrupted": bool(row.disrupted)}
        ops.append(ReplaceOne({"_id": f"{row.location_id}|{date:%Y-%m-%d}"}, doc, upsert=True))
    if ops:
        db.traffic.bulk_write(ops, ordered=False)
    db.traffic.create_index([("location_id", 1), ("date", 1)])
    return len(ops)


def scoring_fingerprint(config: dict, streams: list[str], series: list[tuple[str, str]]) -> str:
    """Hash everything that changes computed scores (rules, streams, locations, configured series)."""
    payload = {"rules": config["rules"], "streams": streams, "locations": config["locations"],
               "series": [list(p) for p in series]}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()[:16]


def validate_publish_period(period: dict) -> None:
    """Refuse to bootstrap an unfinished UTC day (missing intraday 404s must not be frozen as bootstrap_until)."""
    period_end = datetime.fromisoformat(period["end"]).date()
    today_utc = datetime.now(timezone.utc).date()
    if period_end >= today_utc:
        sys.exit(f"refusing to bootstrap unfinished UTC day {period['end']} (today is {today_utc:%Y-%m-%d} UTC)")


def validate_publish_since(db, config: dict, series: list[tuple[str, str]], existing_meta: dict | None,
                           pending: dict | None, since_dt: datetime, origin: datetime,
                           publish_since: str, mongo_db: str) -> None:
    """Ensure --publish-since has a contiguous, complete history in MongoDB before accepting partial upserts."""
    if existing_meta is None or not existing_meta.get("until"):
        sys.exit(f"MongoDB database '{mongo_db}' has no existing full snapshot; run without --publish-since first.")
    if pending is not None:
        sys.exit(f"MongoDB database '{mongo_db}' has an interrupted replacement publish; run full --replace-version first.")
    try:
        until_dt = datetime.strptime(existing_meta["until"], "%Y%m%d%H%M%S")
    except ValueError:
        sys.exit(f"MongoDB database '{mongo_db}' has invalid snapshot until={existing_meta.get('until')!r}.")
    if since_dt > until_dt + timedelta(minutes=15):
        sys.exit(f"MongoDB database '{mongo_db}' only covers up to {existing_meta['until']} UTC, leaving a gap before "
                 f"--publish-since {publish_since}; run a full publish first.")
    if since_dt > origin:
        prev_day = since_dt - timedelta(days=1)
        check_days = [origin] if prev_day == origin else [origin, prev_day]
        for day in check_days:
            for loc in config["locations"]:
                for var, sig in series:
                    doc = db[score_store.COLLECTION].find_one(
                        {"location_id": loc["id"], "loc_variant": var, "signal": sig, "day": day},
                        {"_id": 1, "S_norm": 1},
                    )
                    if doc is None or not any(v is not None for v in (doc.get("S_norm") or ())):
                        sys.exit(f"MongoDB database '{mongo_db}' is missing complete history on {day:%Y-%m-%d} "
                                 f"({loc['id']}/{var}/{sig}) before --publish-since {publish_since}; run a full publish first.")


def acquire_publish_lock(db, publish_id: str | None, version: str, cfg_fp: str,
                         mongo_db: str, ttl_minutes: int = 30) -> None:
    """Reject overlapping snapshot publishes and take a timed lease. Atomic: the lock document is
    inserted (fails if one exists) or taken over only if its lease expired, in one conditional write."""
    if publish_id is None:
        return
    from pymongo.errors import DuplicateKeyError
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    doc = {"_id": "publish_lock", "owner": publish_id, "rules_version": version, "config_fingerprint": cfg_fp,
           "acquired_at": now, "expires_at": now + timedelta(minutes=ttl_minutes)}
    try:
        db.snapshot_meta.insert_one(doc)
        return
    except DuplicateKeyError:
        pass
    expired = {"_id": "publish_lock", "$or": [{"expires_at": {"$lte": now}}, {"expires_at": {"$exists": False}}]}
    if db.snapshot_meta.replace_one(expired, doc).matched_count == 1:
        return
    lock = db.snapshot_meta.find_one({"_id": "publish_lock"}) or {}
    expires = lock.get("expires_at")
    sys.exit(f"MongoDB database '{mongo_db}' has an active publish lock "
             f"(owner={lock.get('owner')}, expires_at={expires.isoformat() + 'Z' if expires else None}).")


def renew_publish_lock(db, lock_owner: str, minutes: int = 30) -> bool:
    """Extend the lease if this publish still owns the lock (one conditional write); False if lost."""
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    res = db.snapshot_meta.update_one({"_id": "publish_lock", "owner": lock_owner},
                                      {"$set": {"expires_at": now + timedelta(minutes=minutes)}})
    return res.matched_count == 1


def start_lock_heartbeat(db, lock_owner: str, every_seconds: int = 300, minutes: int = 30) -> threading.Event:
    """Renew the lease every few minutes while long Spark steps run (evidence, scores, snapshot), so a
    publish longer than the lease is not taken over by another one. Set the returned event to stop."""
    stop = threading.Event()

    def beat() -> None:
        while not stop.wait(every_seconds):
            try:
                if not renew_publish_lock(db, lock_owner, minutes):
                    print(f"WARNING: publish lock {lock_owner} lost; the next ownership check aborts",
                          file=sys.stderr, flush=True)
                    return
            except Exception as err:  # noqa: BLE001 - transient Atlas error: try again next beat
                print(f"WARNING: could not renew publish lock: {err}", file=sys.stderr, flush=True)
    threading.Thread(target=beat, name="publish-lock-heartbeat", daemon=True).start()
    return stop


def verify_publish_ownership(db, lock_owner: str, publish_id: str | None = None,
                             require_current: bool = False, renew_minutes: int | None = 30) -> None:
    """Verify this snapshot publish still holds publish_lock (renewing its lease) and optionally current."""
    lock = db.snapshot_meta.find_one({"_id": "publish_lock"})
    if lock is None or lock.get("owner") != lock_owner or (
            renew_minutes is not None and not renew_publish_lock(db, lock_owner, renew_minutes)):
        raise RuntimeError(
            f"publish lock lost (expected owner={lock_owner}, got={lock.get('owner') if lock else None}); "
            "aborting publish"
        )
    if require_current:
        cur = snapshot.load_meta(db)
        expected_pid = publish_id or lock_owner
        if cur is None or cur.get("publish_id") != expected_pid:
            raise RuntimeError(
                f"snapshot superseded by newer publish (current publish_id={cur.get('publish_id') if cur else None}); "
                "skipping stale cleanup"
            )


def finalize_replace_cleanup(db, publish_id: str) -> None:
    """Delete stale old-version documents only if this run still owns the lock and active snapshot."""
    verify_publish_ownership(db, publish_id, publish_id=publish_id, require_current=True)
    db[score_store.COLLECTION].delete_many({"publish_id": {"$ne": publish_id}})
    db.alerts.delete_many({"publish_id": {"$ne": publish_id}})
    db.snapshot_meta.delete_one({"_id": "pending_cleanup"})
    db.snapshot_meta.delete_one({"_id": "publish_lock"})


def release_publish_lock(db, publish_id: str) -> None:
    """Release publish_lock on exit only if this publish still owns it."""
    lock = db.snapshot_meta.find_one({"_id": "publish_lock"})
    if lock and lock.get("owner") == publish_id:
        db.snapshot_meta.delete_one({"_id": "publish_lock"})


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", required=True)
    parser.add_argument("--batch-out", required=True, help="--out of batch/score_spark.py")
    parser.add_argument("--mentions", required=True)
    parser.add_argument("--counts", required=True)
    parser.add_argument("--target", choices=["redis", "snapshot"], default="redis",
                        help="redis: write the live state to --redis; snapshot: store it in MongoDB for "
                             "live/load_snapshot.py (when the live machine's Redis is not reachable)")
    parser.add_argument("--redis", default=os.environ.get("RISK_REDIS", "redis://localhost:6379/0"))
    parser.add_argument("--redis-prefix", default=os.environ.get("RISK_REDIS_PREFIX", DEFAULT_REDIS_PREFIX))
    parser.add_argument("--mongo", default=os.environ.get("RISK_MONGO", "mongodb://localhost:27017"),
                        help="default: $RISK_MONGO, else local MongoDB")
    parser.add_argument("--mongo-db", default=os.environ.get("RISK_MONGO_DB", DEFAULT_MONGO_DB))
    parser.add_argument("--traffic", help="portwatch_daily.parquet from common/portwatch.py; "
                        "published to MongoDB `traffic` for the dashboard")
    parser.add_argument("--publish-since", help="YYYY-MM-DD: only upsert scores_day and alerts from this UTC day "
                        "onward into MongoDB (full batch history is still used for the snapshot and armed state)")
    parser.add_argument("--replace-version", action="store_true",
                        help="allow overwriting a MongoDB database whose existing snapshot used another rules.version "
                             "or changed location/stream definitions (deletes stale old-config docs only after new write)")
    args = parser.parse_args()

    config = load_config(args.config)
    config_text = yaml.safe_dump(config, sort_keys=False)   # resolved: the live machine needs nothing else
    rules, period, version = config["rules"], config["period"], config["rules"]["version"]
    validate_publish_period(period)
    streams = config_streams(config)
    series = score_store.config_series(config)
    cfg_fp = scoring_fingerprint(config, streams, series)
    variants = sorted({var for var, _ in series})
    origin = datetime.fromisoformat(period["start"])
    end = datetime.fromisoformat(period["end"]) + timedelta(days=1)          # exclusive
    window_bins = int(rules["window_hours"] * 3600 // BIN_SECONDS)
    last_bin = int((end - origin).total_seconds() // BIN_SECONDS) - 1
    horizon, registry_s = rules["url_dedupe_days"] * 96, rules["event_registry_days"] * 86400
    since_dt = None
    if args.publish_since:
        try:
            since_dt = datetime.strptime(args.publish_since, "%Y-%m-%d")
        except ValueError:
            sys.exit(f"--publish-since must be YYYY-MM-DD (got {args.publish_since!r})")
        if since_dt < origin or since_dt >= end:
            sys.exit(f"--publish-since {args.publish_since} falls outside scored period {period['start']} .. {period['end']}")
        if args.replace_version:
            sys.exit("--replace-version cannot be combined with --publish-since; version replacement must publish the full period")
    from pymongo import MongoClient
    db = MongoClient(args.mongo)[args.mongo_db]
    existing_meta = snapshot.load_meta(db) if args.target == "snapshot" else None
    pending = db.snapshot_meta.find_one({"_id": "pending_cleanup"}) if args.target == "snapshot" else None
    if since_dt is not None:
        validate_publish_since(db, config, series, existing_meta, pending, since_dt, origin,
                               args.publish_since, args.mongo_db)

    replace_needed = False
    if existing_meta:
        old_ver = existing_meta.get("rules_version")
        old_fp = existing_meta.get("config_fingerprint")
        if not old_fp and existing_meta.get("config_yaml"):
            old_cfg = yaml.safe_load(existing_meta["config_yaml"]) or {}
            if "rules" in old_cfg and "locations" in old_cfg:
                old_fp = scoring_fingerprint(old_cfg, config_streams(old_cfg), score_store.config_series(old_cfg))
        mismatch = (old_ver and old_ver != version) or (old_fp and old_fp != cfg_fp)
        if mismatch:
            if args.publish_since:
                sys.exit(f"MongoDB database '{args.mongo_db}' holds another rules/locations config "
                         f"(version={old_ver}, fp={old_fp}); cannot use --publish-since with changed definitions. "
                         f"Use another RISK_MONGO_DB or pass --replace-version without --publish-since.")
            if not args.replace_version:
                sys.exit(f"MongoDB database '{args.mongo_db}' holds version={old_ver}, fp={old_fp}, "
                         f"refusing to mix with version={version}, fp={cfg_fp}. "
                         f"Use another RISK_MONGO_DB (e.g. gdelt_risk_{version}) or pass --replace-version.")
            replace_needed = True
    if pending is not None:
        if pending.get("rules_version") != version or pending.get("config_fingerprint") != cfg_fp:
            if not args.replace_version:
                sys.exit(f"MongoDB database '{args.mongo_db}' has an interrupted replacement publish; pass --replace-version.")
        replace_needed = True
    publish_id = uuid.uuid4().hex if replace_needed else None
    lock_owner = (publish_id or f"pub:{uuid.uuid4().hex}") if args.target == "snapshot" else None
    heartbeat = None
    if lock_owner is not None:
        acquire_publish_lock(db, lock_owner, version, cfg_fp, args.mongo_db)
        heartbeat = start_lock_heartbeat(db, lock_owner)
    spark = build_session("gdelt-risk-bootstrap", 8)
    out = args.batch_out.rstrip("/")
    if args.target == "redis":
        import redis
        sink = RedisSink(redis.Redis.from_url(args.redis), args.redis_prefix)
    else:
        sink = SnapshotSink()

    tied = (spark.read.parquet(f"{out}/relevant_events/rules_version={version}")
            .where(F.col("loc_variant").isin(*variants))
            .withColumn("added_epoch", F.col("added").cast("long")).cache())

    # 1. registry: events that future mentions may still reference
    entry = F.struct(F.col("location_id").alias("loc"), F.col("loc_variant").alias("var"),
                     F.col("incident").alias("incident"), F.col("incident_weight").alias("iw"),
                     F.col("weight").alias("w"), F.col("added_epoch").alias("added"),
                     F.coalesce("SOURCEURL", F.lit("")).alias("url"))   # the event's own article (alert evidence)
    registry = (tied.where(F.col("added_epoch") >= epoch(end) - registry_s)
                .groupBy("event_id").agg(F.to_json(F.collect_list(entry)).alias("value"))
                .select(F.concat(F.lit("ev:"), F.col("event_id").cast("string")).alias("key"), "value"))
    emit(registry, sink, "set")

    # 2. incident chaining state from the last event of every key; recent source URLs
    latest = Window.partitionBy("incident_key").orderBy(F.desc("added_epoch"), F.desc("event_id"))
    last = tied.withColumn("_rn", F.row_number().over(latest)).where(F.col("_rn") == 1)
    chain = last.select(F.concat(F.lit("inc:"), "incident_key").alias("key"),
                        F.explode(F.create_map(
                            F.lit("last"), F.col("added_epoch").cast("string"),
                            F.lit("seq"), F.element_at(F.split("incident", "#"), -1),
                            F.lit("weight"), F.col("incident_weight").cast("string"))).alias("field", "value"))
    emit(chain, sink, "hset", ttl=None)
    recent_url = Window.partitionBy("incident").orderBy(F.desc("added_epoch"), F.desc("event_id"))
    urls = (tied.where(F.col("added_epoch") >= epoch(end) - registry_s)
            .withColumn("_rn", F.row_number().over(recent_url)).where(F.col("_rn") <= 5)
            .groupBy("incident").agg(F.sort_array(F.collect_list(F.struct("_rn", F.coalesce("SOURCEURL", F.lit(""))
                                                                          .alias("u")))).alias("l"))
            .select(F.concat(F.lit("incurl:"), "incident").alias("key"), F.col("l.u").alias("members")))
    emit(urls, sink, "rpush")

    # 3. sightings over the last H days + window_hours, with the same filters as the batch job
    lo = (end - timedelta(minutes=15 * (horizon + window_bins)) - timedelta(days=1)).strftime("%Y%m%d%H%M%S")
    hi = end.strftime("%Y%m%d%H%M%S")
    age = F.col("available") - F.col("added_epoch")
    m = (spark.read.parquet(args.mentions).where((F.col("batch") >= lo) & (F.col("batch") < hi)
                                                 & F.col("stream").isin(*streams)
                                                 & (F.col("batch") >= origin.strftime("%Y%m%d%H%M%S")))
         .select(F.col("GLOBALEVENTID").cast("long").alias("event_id"), F.col("MentionIdentifier").alias("url"),
                 F.to_timestamp("batch", "yyyyMMddHHmmss").cast("long").alias("available"))
         .join(tied.select("event_id", "location_id", "loc_variant", "incident", "weight", "incident_weight",
                           "added_epoch"), "event_id")
         .where((age >= 0) & (age <= registry_s))
         .withColumn("bin", F.floor((F.col("available") - epoch(origin)) / BIN_SECONDS))
         .withColumn("_", F.lit("_")).cache())
    for signal, unit, weight_col in (("incident", "incident", "incident_weight"), ("event", "event_id", "weight"),
                                     ("count", "_", None)):
        signal_variants = [var for var, sig in series if sig == signal]
        if not signal_variants:
            continue
        ms = m.where(F.col("loc_variant").isin(*signal_variants))
        key_series = F.concat_ws("|", "location_id", "loc_variant", F.lit(signal))
        unit_str = F.col(unit).cast("string")
        seen = (ms.groupBy("location_id", "loc_variant", unit, "url").agg(F.max("bin").alias("last"))
                .where(F.col("last") > last_bin - horizon)
                .select(F.concat_ws(":", F.lit("seen"), key_series, unit_str, "url").alias("key"),
                        F.col("last").cast("string").alias("value")))
        emit(seen, sink, "set")
        fresh = new_sightings(ms, [unit], horizon).where(F.col("bin") > last_bin - window_bins)
        win = (fresh.groupBy("location_id", "loc_variant", unit, "bin").agg(F.count("*").alias("n"))
               .select(F.concat_ws(":", F.lit("win"), key_series, F.col("bin").cast("string")).alias("key"),
                       unit_str.alias("field"), F.col("n").cast("string").alias("value")))
        emit(win, sink, "hset")
        weight = F.col(weight_col) if weight_col else F.lit(1.0)
        weights = (ms.groupBy("location_id", "loc_variant", unit).agg(F.max(weight).alias("w"))
                   .select(F.concat_ws(":", F.lit("w"), key_series).alias("key"), unit_str.alias("field"),
                           F.col("w").cast("string").alias("value")))
        # Do not expire the shared weights hash: live runs add entries without refreshing hash TTL.
        emit(weights, sink, "hset", ttl=None)
    evbin = (m.where(F.col("bin") > last_bin - window_bins)
             .groupBy("location_id", "loc_variant", "bin").agg(F.collect_set(F.col("event_id").cast("string"))
                                                                .alias("members"))
             .select(F.concat_ws(":", F.lit("evbin"), F.concat_ws("|", "location_id", "loc_variant"),
                                 F.col("bin").cast("string")).alias("key"), "members"))
    emit(evbin, sink, "sadd")

    # 4. global volume per bin (trailing window) and its rolling sum (last baseline_days + 2 days)
    counts = (spark.read.parquet(args.counts).where((F.col("rows") > 0) & (F.col("batch") < hi)
                                                    & F.col("stream").isin(*streams)
                                                    & (F.col("batch") >= origin.strftime("%Y%m%d%H%M%S")))
              .groupBy("batch").agg(F.sum("rows").alias("rows")).toPandas())
    counts["bin"] = ((pd.to_datetime(counts["batch"], format="%Y%m%d%H%M%S") - origin) // pd.Timedelta(minutes=15))
    rows = counts.set_index("bin")["rows"].reindex(range(last_bin + 1), fill_value=0).to_numpy()
    rolling = pd.Series(rows, dtype=float).rolling(window_bins, min_periods=1).sum().to_numpy()
    day_bins = max(window_bins, 96)
    g_lo = max(0, last_bin - 2 * day_bins + 1)
    r_lo = max(0, last_bin - (rules["baseline_days"] + 2) * day_bins + 1)
    sink.add("hset", "global", {str(b): int(rows[b]) for b in range(g_lo, last_bin + 1)})
    sink.add("hset", "global_rolling", {str(b): float(rolling[b]) for b in range(r_lo, last_bin + 1)})

    # 5. score history and alerts into MongoDB (configured series only); hysteresis state at T
    allowed = F.lit(False)
    for var, sig in series:
        allowed = allowed | ((F.col("loc_variant") == var) & (F.col("signal") == sig))
    scores = (spark.read.parquet(f"{out}/score_15min/rules_version={version}")
              .withColumn("time_epoch", F.col("time").cast("long")).drop("time").where(allowed).cache())
    alerts = (spark.read.parquet(f"{out}/alerts/rules_version={version}")
              .withColumn("time_epoch", F.col("time").cast("long")).drop("time").where(allowed))
    location_ids = [loc["id"] for loc in config["locations"]]
    try:
        if lock_owner is not None:
            verify_publish_ownership(db, lock_owner, require_current=False)
        if publish_id is not None:
            db.snapshot_meta.replace_one(
                {"_id": "pending_cleanup"},
                {"_id": "pending_cleanup", "publish_id": publish_id, "rules_version": version,
                 "config_fingerprint": cfg_fp, "started_at": datetime.now(timezone.utc).replace(tzinfo=None)},
                upsert=True,
            )
        if since_dt is not None:
            since_epoch = epoch(since_dt)
            target_alerts = alerts.where(F.col("time_epoch") >= since_epoch)
            evidence_map = build_alert_evidence(spark, target_alerts, tied, args.mentions, streams, origin, rules)
            n_days = publish_scores(scores.where(F.col("time_epoch") >= since_epoch), db, series)
            n_alerts = publish_alerts(target_alerts, db, version, location_ids, series, since_dt, end,
                                      evidence_map=evidence_map)
        else:
            evidence_map = build_alert_evidence(spark, alerts, tied, args.mentions, streams, origin, rules)
            n_days = publish_scores(scores, db, series, publish_id=publish_id)
            n_alerts = publish_alerts(alerts, db, version, location_ids, series, origin, end,
                                      publish_id=publish_id, evidence_map=evidence_map)
        n_traffic = publish_traffic(args.traffic, db) if args.traffic else 0

        def final_armed(frame: pd.DataFrame) -> pd.DataFrame:
            armed = True
            for z, n, lvl in frame.sort_values("time_epoch")[["z", "n_events", "level_pct"]].itertuples(index=False):
                _, armed = alert_step(armed, z, n, rules, lvl)
            return pd.DataFrame({"series": [f"{frame.location_id.iloc[0]}|{frame.loc_variant.iloc[0]}|"
                                            f"{frame.signal.iloc[0]}"], "armed": ["1" if armed else "0"]})
        armed = (scores.select("location_id", "loc_variant", "signal", "time_epoch", "z", "n_events", "level_pct")
                 .groupBy("location_id", "loc_variant", "signal")
                 .applyInPandas(final_armed, T.StructType([T.StructField("series", T.StringType()),
                                                           T.StructField("armed", T.StringType())])).toPandas())
        if len(armed):
            sink.add("hset", "armed", dict(zip(armed["series"], armed["armed"])))
        # current state of the primary series, so the dashboard ranking is filled before the first live batch
        primary = config.get("primary", DEFAULT_PRIMARY)
        latest = (scores.where((F.col("loc_variant") == primary["loc_variant"]) & (F.col("signal") == primary["signal"])
                               & (F.col("time_epoch") == F.lit(epoch(end) - BIN_SECONDS)))
                  .select("location_id", "time_epoch", "z", "level_pct", "S", "n_events").collect())
        nan = float("nan")   # a series without a baseline yet has z / level None; stored as NaN like stream/state.py
        for row in latest:
            z = 0.0 if row["z"] is None or np.isnan(row["z"]) else row["z"]
            level = 0.0 if row["level_pct"] is None or np.isnan(row["level_pct"]) else row["level_pct"]
            sink.add("zadd", "rank:z", {row["location_id"]: z})
            sink.add("zadd", "rank:level", {row["location_id"]: level})
            t = (datetime(1970, 1, 1) + timedelta(seconds=row["time_epoch"])).isoformat()
            sink.add("hset", f"current:{row['location_id']}", {
                "time": t, "z": nan if row["z"] is None else row["z"],
                "level_pct": nan if row["level_pct"] is None else row["level_pct"],
                "S": nan if row["S"] is None else row["S"], "n_events": row["n_events"] or 0})
        until = (end - timedelta(minutes=15)).strftime("%Y%m%d%H%M%S")
        row_hash = F.xxhash64("location_id", "loc_variant", "signal", "time_epoch",
                              F.round("S_norm", 6), "n_events")
        digest_row = scores.agg(F.count("*").alias("n"), F.bit_xor(row_hash).alias("x"),
                                F.sum(F.round("S_norm", 6)).alias("s"), F.sum("n_events").alias("e")).first()
        digest_payload = (f"{until}|{version}|{cfg_fp}|{int(digest_row.n or 0)}|{int(digest_row.x or 0)}|"
                          f"{round(float(digest_row.s or 0.0), 6)}|{int(digest_row.e or 0)}")
        bootstrap_id = hashlib.sha256(digest_payload.encode()).hexdigest()[:16]
        sink.add("set", "bootstrap_id", bootstrap_id)
        sink.add("set", "bootstrap_until", until)
        sink.flush()
        where = f"Redis {args.redis_prefix}*"
        if args.target == "snapshot":
            verify_publish_ownership(db, lock_owner, require_current=False)
            meta = sink.save(db, until, config_text, rules_version=version,
                             config_fingerprint=cfg_fp, publish_id=publish_id)
            where = (f"MongoDB snapshot {meta['sid']} ({meta['ops']} operations, {meta['bytes'] / 1e6:.1f} MB "
                     f"compressed, {meta['raw_bytes'] / 1e6:.1f} MB raw)")
        if publish_id is not None:
            finalize_replace_cleanup(db, publish_id)
    finally:
        if heartbeat is not None:
            heartbeat.set()
        if lock_owner is not None:
            release_publish_lock(db, lock_owner)
    print(f"bootstrapped live state up to {until} into {where}: {len(series)} series per location, "
          f"{n_days} score day-documents, {n_alerts} alerts, {n_traffic} PortWatch days", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
