"""Incremental scoring state for the live path: Redis for hot state, MongoDB for history.

The batch job computes everything over a whole history. The live scorer sees one
15-minute GDELT batch at a time and must reach the same numbers, so it keeps just
enough state to apply the rules incrementally:

Redis (prefix-namespaced, logical times stored as bin numbers so replays work):
  ev:{event_id}            registry: list of {loc, var, incident, iw, w, added}  (a mention may
                           reference an event from an earlier batch)
  inc:{incident_key}       incident chaining: last added time, sequence number, first-event weight
  seen:{series}|{unit}|{url}  last bin this (unit, URL) was seen (30-day de-dup horizon)
  win:{series}:{bin}       hash unit -> new sightings in that bin (the 24 h window is 96 of these)
  w:{series}               hash unit -> weight
  evbin:{loc}|{var}:{bin}  set of events with a mention in that bin (n_events guard)
  global / global_rolling  global events per bin, and its trailing 24 h sum
  armed                    hash series -> alert hysteresis state
  rank:z, rank:level       sorted sets for the dashboard (primary series only)
  applied, done            idempotency: chunks applied, batches scored
  channel {prefix}alerts   pub/sub push of new alerts

MongoDB:
  scores_day  one document per series per day, 96 slots (common/score_store.py): history for the
              baseline and long-run level, and the dashboard's series
  alerts      one document per alert (deterministic _id), with the top contributing incidents/events

Only the configured series (config key `series`, default every variant x signal) are kept.
  batches   one document per scored batch: rows, processing time, lag behind GDELT (kept 30 days)

All decisions go through common.scoring, the same code the batch job uses.
"""

from __future__ import annotations

import json
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common import score_store  # noqa: E402
from common.gdelt import stamp_after  # noqa: E402
from common.score_store import BIN_SECONDS, DEFAULT_PRIMARY, GC_SECONDS, SIGNALS, VARIANTS  # noqa: E402
from common.scoring import alert_step, day_baseline, global_reference, level_pct, normalise, scale_factor  # noqa: E402

BATCH_LOG_DAYS = 30   # wall-clock expiry for garbage collection only; logic uses bins
DONE_KEEP_DAYS = 3   # `done` / `applied` keep the last few days; older contiguous stamps fold into `done_floor`


class LiveState:
    def __init__(self, config: dict, redis_client, mongo_db, prefix: str = "",
                 history_cache_dir: str | Path | None = None) -> None:
        self.rules = config["rules"]
        self.config = config
        self.r = redis_client
        self.db = mongo_db
        self.p = prefix
        self.history_cache = Path(history_cache_dir) if history_cache_dir else None
        self.origin = datetime.fromisoformat(config["period"]["start"])
        self.window_bins = int(self.rules["window_hours"] * 3600 // BIN_SECONDS)
        self.horizon = self.rules["url_dedupe_days"] * 96
        self.registry_seconds = self.rules["event_registry_days"] * 86400
        self.gap_seconds = self.rules["incident_gap_hours"] * 3600
        self.primary = config.get("primary", DEFAULT_PRIMARY)
        self.pairs = set(score_store.config_series(config))
        self.variants = {var for var, _ in self.pairs}
        self.series = [(loc["id"], var, sig) for loc in config["locations"] for var in VARIANTS for sig in SIGNALS
                       if (var, sig) in self.pairs]
        # Warm start: batch/bootstrap_live.py covered everything up to this stamp.
        self.until = self.r.get(self.k("bootstrap_until")) or ""
        self.snapshot_id = self.r.get(self.k("bootstrap_id")) or ""
        self.until_epoch = (self.epoch(datetime.strptime(self.until, "%Y%m%d%H%M%S")) if self.until else -1)
        # Every stamp <= done_floor was scored contiguously; `done` only holds the stamps after it.
        self.done_floor = self.r.get(self.k("done_floor")) or ""
        done = self.r.smembers(self.k("done"))
        if self.until or self.done_floor:
            cursor = max(self.until, self.done_floor)
            while stamp_after(cursor) in done:
                cursor = stamp_after(cursor)
            self.last_contiguous = cursor
        elif done:
            cursor = min(done)
            while stamp_after(cursor) in done:
                cursor = stamp_after(cursor)
            self.last_contiguous = cursor
        else:
            self.last_contiguous = ""
        self._reference: dict = {}   # day -> global reference
        self._baseline: dict = {}    # (day, series) -> day_baseline() result
        self._history: dict = {}     # series -> (S_norm values, times, first day not loaded yet)
        score_store.ensure_indexes(self.db)
        self.db.alerts.create_index([("time", 1)])
        # The batch log is operational only (lag, processing time): keep 30 days, not the whole run.
        self.db.batches.create_index([("scored_at", 1)], expireAfterSeconds=BATCH_LOG_DAYS * 86400)

    # ------------------------------------------------------------ helpers
    def k(self, *parts) -> str:
        return self.p + ":".join(str(p) for p in parts)

    def bin_of(self, stamp: str) -> int:
        return int((datetime.strptime(stamp, "%Y%m%d%H%M%S") - self.origin).total_seconds() // BIN_SECONDS)

    def time_of(self, b: int) -> datetime:
        return self.origin + timedelta(minutes=15 * b)

    @staticmethod
    def epoch(t: datetime) -> int:
        return int((t - datetime(1970, 1, 1)).total_seconds())

    def check_continuity(self, stamp: str) -> None:
        """Refuse to process a batch if there is an unscored 15-minute gap before it."""
        if self._finished(stamp):
            return
        if self.last_contiguous:
            expected_next = stamp_after(self.last_contiguous)
            if stamp > expected_next:
                raise RuntimeError(f"missing batch {expected_next} before {stamp}; refusing to skip gap")

    def _finished(self, stamp: str) -> bool:
        """Covered by the snapshot, already folded into done_floor, or scored."""
        return (stamp <= self.until or (bool(self.done_floor) and stamp <= self.done_floor)
                or bool(self.r.sismember(self.k("done"), stamp)))

    def applied(self, name: str) -> bool:
        """Whether a Kafka chunk ("table|stamp|stream|chunk") was already applied (re-delivery after a restart)."""
        parts = name.split("|")
        if self.done_floor and len(parts) > 1 and parts[1] <= self.done_floor:
            return True
        return bool(self.r.sismember(self.k("applied"), name))

    def _prune(self, stamp: str) -> None:
        """Once a day: fold contiguously scored stamps older than DONE_KEEP_DAYS into done_floor and drop
        them (and their chunk names) from `done` / `applied`, so neither set grows with the run."""
        cutoff = stamp_after(stamp, -96 * DONE_KEEP_DAYS)
        floor = min(self.last_contiguous, cutoff) if self.last_contiguous else ""
        if not floor or (self.done_floor and floor <= self.done_floor):
            return
        old_done = [m for m in self.r.smembers(self.k("done")) if m <= floor]
        old_applied = [m for m in self.r.smembers(self.k("applied"))
                       if len(m.split("|")) > 1 and m.split("|")[1] <= floor]
        pipe = self.r.pipeline()
        pipe.set(self.k("done_floor"), floor)
        for i in range(0, len(old_done), 5000):
            pipe.srem(self.k("done"), *old_done[i:i + 5000])
        for i in range(0, len(old_applied), 5000):
            pipe.srem(self.k("applied"), *old_applied[i:i + 5000])
        pipe.execute()
        self.done_floor = floor

    def mark_applied(self, names: list[str]) -> None:
        if names:
            self.r.sadd(self.k("applied"), *names)

    def registered(self, event_ids) -> set[int]:
        ids = list(event_ids)
        found = set()
        for i in range(0, len(ids), 5000):
            chunk = ids[i:i + 5000]
            values = self.r.mget([self.k("ev", e) for e in chunk])
            found.update(e for e, v in zip(chunk, values) if v is not None)
        staged = self.r.smembers(self.k("stage_ids"))
        if staged:
            found.update(e for e in ids if str(e) in staged)
        return found

    def stage_batch(self, stamp: str, tied_rows: list[dict], mention_rows: list[tuple[int, str]],
                    chunk_meta: dict[tuple[str, str], tuple[set[int], int | None]] | None = None) -> None:
        """Buffer events/mentions and chunk completeness metadata when marker has not arrived yet."""
        if not stamp or self._finished(stamp):
            return
        if not tied_rows and not mention_rows and not chunk_meta:
            return
        pipe = self.r.pipeline()
        pipe.sadd(self.k("staged_stamps"), stamp)
        if tied_rows:
            pipe.rpush(self.k("stage_ev", stamp), *[json.dumps(r) for r in tied_rows])
            pipe.expire(self.k("stage_ev", stamp), GC_SECONDS)
            pipe.sadd(self.k("stage_ids"), *[str(r["event_id"]) for r in tied_rows])
        if mention_rows:
            pipe.rpush(self.k("stage_mn", stamp), *[json.dumps([e, u]) for e, u in mention_rows])
            pipe.expire(self.k("stage_mn", stamp), GC_SECONDS)
        if chunk_meta:
            existing_raw = self.r.hgetall(self.k("stage_chunks", stamp))
            updates = {}
            for (table, stream), (seen, n_chunks) in chunk_meta.items():
                field = f"{table}|{stream}"
                cur = json.loads(existing_raw[field]) if field in existing_raw else {"chunks": [], "n": None}
                merged = sorted(set(cur["chunks"]) | seen)
                exp = n_chunks if n_chunks is not None else cur["n"]
                updates[field] = json.dumps({"chunks": merged, "n": exp})
            if updates:
                pipe.hset(self.k("stage_chunks", stamp), mapping=updates)
                pipe.expire(self.k("stage_chunks", stamp), GC_SECONDS)
        pipe.execute()

    def verify_complete(self, stamp: str, expected_streams: list[str],
                        local_meta: dict[tuple[str, str], tuple[set[int], int | None]]) -> None:
        """Verify all expected chunks (0..n_chunks-1) arrived for both tables and every stream."""
        if self._finished(stamp):
            return
        staged_raw = self.r.hgetall(self.k("stage_chunks", stamp))
        for table in ("events", "mentions"):
            for stream in expected_streams:
                field = f"{table}|{stream}"
                seen, exp = local_meta.get((table, stream), (set(), None))
                if field in staged_raw:
                    cur = json.loads(staged_raw[field])
                    seen = set(seen) | set(cur.get("chunks", ()))
                    if exp is None:
                        exp = cur.get("n")
                if exp is None or exp < 1 or seen != set(range(exp)):
                    raise RuntimeError(f"incomplete Kafka batch {stamp} ({table}/{stream}): "
                                       f"got chunks {sorted(seen)}, expected 0..{(exp or 0) - 1}")

    def pop_staged(self, stamp: str, tied_rows: list[dict], mention_rows: list[tuple[int, str]]):
        """Merge previously staged events/mentions for `stamp` with the current micro-batch's rows."""
        if not self.r.sismember(self.k("staged_stamps"), stamp):
            return tied_rows, mention_rows
        pipe = self.r.pipeline()
        pipe.lrange(self.k("stage_ev", stamp), 0, -1)
        pipe.lrange(self.k("stage_mn", stamp), 0, -1)
        ev_raw, mn_raw = pipe.execute()
        staged_ev = [json.loads(x) for x in (ev_raw or ())]
        staged_mn = [tuple(json.loads(x)) for x in (mn_raw or ())]
        seen_ev: set[tuple] = set()
        merged_ev: list[dict] = []
        for row in staged_ev + tied_rows:
            k = (row["event_id"], row["location_id"], row["loc_variant"])
            if k not in seen_ev:
                seen_ev.add(k)
                merged_ev.append(row)
        return merged_ev, staged_mn + mention_rows

    def clear_staged(self, stamp: str, event_ids) -> None:
        pipe = self.r.pipeline()
        pipe.delete(self.k("stage_ev", stamp), self.k("stage_mn", stamp), self.k("stage_chunks", stamp))
        pipe.srem(self.k("staged_stamps"), stamp)
        ids = [str(e) for e in set(event_ids)]
        if ids:
            pipe.srem(self.k("stage_ids"), *ids)
        pipe.execute()

    # ------------------------------------------------------------ events
    def apply_events(self, tied: list[dict]) -> None:
        """Assign incidents and register tied events. `tied` rows come from the shared Spark
        assign_locations(): event_id, location_id, loc_variant, added_epoch (UTC seconds),
        weight, EventRootCode, Actor1Code, Actor2Code, SOURCEURL."""
        tied = [row for row in tied if int(row["added_epoch"]) > self.until_epoch and row["loc_variant"] in self.variants]
        if not tied:
            return
        event_ids = sorted({row["event_id"] for row in tied})
        existing_raw = self.r.mget([self.k("ev", e) for e in event_ids])
        existing_map = {e: (json.loads(v) if v else []) for e, v in zip(event_ids, existing_raw)}
        already_tied = {(e, entry["loc"], entry["var"]) for e, entries in existing_map.items() for entry in entries}
        tied = [row for row in tied if (row["event_id"], row["location_id"], row["loc_variant"]) not in already_tied]
        if not tied:
            return
        for row in tied:
            pair = "~".join(sorted([row["Actor1Code"] or "", row["Actor2Code"] or ""]))
            key = f"{row['location_id']}|{row['loc_variant']}|{row['EventRootCode']}"
            row["_key"] = f"{key}|{pair}" if "actors" in self.rules["incident_key"] else key
        tied.sort(key=lambda r: (r["_key"], r["added_epoch"], r["event_id"]))
        keys = sorted({row["_key"] for row in tied})
        pipe = self.r.pipeline()
        for key in keys:
            pipe.hgetall(self.k("inc", key))
        state = {key: (s or None) for key, s in zip(keys, pipe.execute())}

        registry: dict[int, list] = defaultdict(list)
        pipe = self.r.pipeline()
        for row in tied:
            added = int(row["added_epoch"])
            st = state[row["_key"]]
            if st is None or added - int(st["last"]) > self.gap_seconds:
                if st is None:
                    seq = f"{added}:1"
                elif ":" in str(st["seq"]):
                    prefix, num = str(st["seq"]).rsplit(":", 1)
                    seq = f"{prefix}:{int(num) + 1}"
                else:
                    seq = str(int(st["seq"]) + 1)
                st = {"last": added, "seq": seq, "weight": row["weight"]}
            else:
                st = {**st, "last": added}
            state[row["_key"]] = st
            incident = f"{row['_key']}#{st['seq']}"
            registry[row["event_id"]].append({"loc": row["location_id"], "var": row["loc_variant"],
                                              "incident": incident, "iw": float(st["weight"]),
                                              "w": float(row["weight"]), "added": added,
                                              "url": row["SOURCEURL"] or ""})
            pipe.lpush(self.k("incurl", incident), row["SOURCEURL"] or "")
            pipe.ltrim(self.k("incurl", incident), 0, 4)
            pipe.expire(self.k("incurl", incident), GC_SECONDS)
        for event_id, entries in registry.items():
            old_by_lv = {(e["loc"], e["var"]): e for e in existing_map.get(event_id, [])}
            for e in entries:
                old_by_lv[(e["loc"], e["var"])] = e
            pipe.set(self.k("ev", event_id), json.dumps(list(old_by_lv.values())), ex=GC_SECONDS)
        for key, st in state.items():
            pipe.hset(self.k("inc", key), mapping=st)
        pipe.execute()

    # ------------------------------------------------------------ mentions
    def apply_mentions(self, stamp: str, mentions: list[tuple[int, str]]) -> None:
        """Record new (unit, URL) sightings for one batch. mentions: (event_id, url)."""
        if not mentions or stamp <= self.until:
            return
        b = self.bin_of(stamp)
        available = self.epoch(datetime.strptime(stamp, "%Y%m%d%H%M%S"))
        ids = sorted({e for e, _ in mentions})
        entries = {e: json.loads(v) for e, v in zip(ids, self.r.mget([self.k("ev", e) for e in ids])) if v}

        sightings = []   # (seen_key, series, unit, weight, loc, var, event_id)
        for event_id, url in mentions:
            for entry in entries.get(event_id, []):
                if not 0 <= available - entry["added"] <= self.registry_seconds:
                    continue
                loc, var = entry["loc"], entry["var"]
                for signal, unit, weight in (("incident", entry["incident"], entry["iw"]),
                                             ("event", event_id, entry["w"]), ("count", "_", 1.0)):
                    if (var, signal) not in self.pairs:
                        continue
                    series = f"{loc}|{var}|{signal}"
                    sightings.append((self.k("seen", series, unit, url), series, unit, weight, loc, var, event_id))
        if not sightings:
            return
        seen_keys = list(dict.fromkeys(s[0] for s in sightings))
        last = dict(zip(seen_keys, self.r.mget(seen_keys)))

        pipe = self.r.pipeline()
        decided: set[str] = set()
        active: dict[str, set] = defaultdict(set)
        for seen_key, series, unit, weight, loc, var, event_id in sightings:
            active[f"{loc}|{var}"].add(event_id)
            if seen_key in decided:
                continue   # same (unit, URL) twice in one batch: one sighting
            decided.add(seen_key)
            previous = last[seen_key]
            if previous is None or b - int(previous) > self.horizon:
                pipe.hincrby(self.k("win", series, b), unit, 1)
                pipe.expire(self.k("win", series, b), GC_SECONDS)
                pipe.hsetnx(self.k("w", series), unit, weight)
            pipe.set(seen_key, b, ex=GC_SECONDS)
        for loc_var, events in active.items():
            pipe.sadd(self.k("evbin", loc_var, b), *events)
            pipe.expire(self.k("evbin", loc_var, b), GC_SECONDS)
        pipe.execute()

    # ------------------------------------------------------------ scoring
    def _global_factor(self, b: int, global_events: int) -> float:
        bins = list(range(max(0, b - self.window_bins + 1), b + 1))
        self.r.hset(self.k("global"), b, global_events)
        rows = self.r.hmget(self.k("global"), bins)
        rolling = float(sum(int(v) for v in rows if v is not None))
        self.r.hset(self.k("global_rolling"), b, rolling)
        day = self.time_of(b).replace(hour=0, minute=0)
        if day not in self._reference:
            lo = max(0, self.bin_of_dt(day - timedelta(days=self.rules["baseline_days"])))
            hi = self.bin_of_dt(day)
            prior = self.r.hmget(self.k("global_rolling"), list(range(lo, hi))) if hi > lo else []
            self._reference[day] = global_reference(np.array([float(v) for v in prior if v is not None]))
        reference = self._reference[day]
        factor = float(scale_factor(rolling, reference))
        return max(factor, 0.25)

    def bin_of_dt(self, t: datetime) -> int:
        return int((t - self.origin).total_seconds() // BIN_SECONDS)

    def _cache_path(self, series: tuple) -> Path | None:
        if self.history_cache is None:
            return None
        db_name = getattr(self.db, "name", "db")
        loc, var, sig = series
        return self.history_cache / f"{db_name}__{loc}__{var}__{sig}.npz"

    def _load_cached_history(self, series: tuple):
        path = self._cache_path(series)
        if path is None or not path.exists():
            return np.empty(0), np.empty(0, "datetime64[ns]"), None
        try:
            with np.load(path, allow_pickle=False) as data:
                sid = str(data["snapshot_id"].item()) if "snapshot_id" in data.files else None
                cache_origin = str(data["origin"].item()) if "origin" in data.files else None
                if (str(data["until"].item()) != self.until
                        or str(data["version"].item()) != str(self.rules["version"])
                        or sid != self.snapshot_id
                        or cache_origin != self.origin.isoformat()):
                    return np.empty(0), np.empty(0, "datetime64[ns]"), None
                loaded_until = datetime.fromisoformat(str(data["loaded_until"].item()))
                return data["values"], data["times"].astype("datetime64[ns]"), loaded_until
        except Exception:
            return np.empty(0), np.empty(0, "datetime64[ns]"), None

    def _save_cached_history(self, series: tuple, values: np.ndarray, times: np.ndarray, loaded_until: datetime) -> None:
        path = self._cache_path(series)
        if path is None:
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.stem + ".tmp.npz")
        np.savez_compressed(tmp, values=values, times=times.astype("datetime64[ns]"),
                            loaded_until=loaded_until.isoformat(), until=self.until,
                            version=str(self.rules["version"]), snapshot_id=self.snapshot_id,
                            origin=self.origin.isoformat())
        tmp.replace(path)

    def _day_stats(self, day: datetime, series: tuple):
        key = (day, series)
        if key not in self._baseline:
            # Batches arrive in time order, so a new day retires every cached day before it. Each entry
            # holds the series' sorted history (about 1.4 MB per series over 5 years); keeping old days
            # would grow memory by that much per series every day the scorer runs.
            self._baseline = {k: v for k, v in self._baseline.items() if k[0] >= day}
            self._reference = {d: v for d, v in self._reference.items() if d >= day}
            # History is loaded from local cache when valid, and only days after loaded_until hit MongoDB.
            if series not in self._history:
                values, times, loaded_until = self._load_cached_history(series)
            else:
                values, times, loaded_until = self._history[series]
            if loaded_until is None or loaded_until < day:
                since = self.origin if loaded_until is None else max(loaded_until, self.origin)
                new_values, new_times = score_store.read_history(self.db, *series, since, day)
                values, times = np.concatenate([values, new_values]), np.concatenate([times, new_times])
                self._history[series] = (values, times, day)
                self._save_cached_history(series, values, times, day)
            else:
                self._history[series] = (values, times, loaded_until)
            self._baseline[key] = day_baseline(values, times, np.datetime64(day, "ns"),
                                               np.datetime64(self.origin, "ns"), self.rules)
        return self._baseline[key]

    def score(self, stamp: str, global_events: int) -> dict:
        """Score every series at this batch. Returns a summary of what was written."""
        began = time.time()
        if self._finished(stamp):
            return {"stamp": stamp, "skipped": True}
        self.check_continuity(stamp)
        b = self.bin_of(stamp)
        t = self.time_of(b)
        day = t.replace(hour=0, minute=0)
        factor = self._global_factor(b, global_events)
        bins = list(range(max(0, b - self.window_bins + 1), b + 1))

        pipe = self.r.pipeline()
        for loc, var, sig in self.series:
            series = f"{loc}|{var}|{sig}"
            for bb in bins:
                pipe.hgetall(self.k("win", series, bb))
        loc_vars = sorted({(loc, var) for loc, var, _ in self.series})
        for loc, var in loc_vars:
            pipe.sunion([self.k("evbin", f"{loc}|{var}", bb) for bb in bins])
        results = pipe.execute()

        n_events = dict(zip(loc_vars, (len(s) for s in results[-len(loc_vars):])))
        step = len(bins)
        counts_list: list[dict[str, int]] = []
        active_queries: list[tuple[int, str, list[str]]] = []
        for i, (loc, var, sig) in enumerate(self.series):
            block = results[i * step:(i + 1) * step]
            counts: dict[str, int] = defaultdict(int)
            for h in block:
                for unit, n in h.items():
                    counts[unit] += int(n)
            counts_list.append(counts)
            if sig != "count" and counts:
                active_queries.append((i, f"{loc}|{var}|{sig}", sorted(counts)))

        weights_by_idx: dict[int, dict[str, str]] = {}
        if active_queries:
            w_pipe = self.r.pipeline()
            for _, series_name, units in active_queries:
                w_pipe.hmget(self.k("w", series_name), units)
            for (i, _, units), vals in zip(active_queries, w_pipe.execute()):
                weights_by_idx[i] = {u: v for u, v in zip(units, vals) if v is not None}

        docs, alerts, primary_rank = [], [], []
        armed_all = self.r.hgetall(self.k("armed"))
        armed_updates = {}
        for i, (loc, var, sig) in enumerate(self.series):
            counts = counts_list[i]
            weights = weights_by_idx.get(i, {})
            if sig == "count":
                s_raw = float(sum(counts.values()))
                contributions = {}
            else:
                contributions = {u: float(weights[u]) * float(np.log1p(n)) for u, n in counts.items()}
                s_raw = float(sum(contributions.values()))
            s, s_norm = (float(x[0]) for x in normalise([s_raw], [factor]))
            stats = self._day_stats(day, (loc, var, sig))
            mu = sigma = z = level = float("nan")
            if stats is not None:
                mu, sigma = stats["mu"], stats["sigma"]
                z = (s_norm - mu) / sigma
                level = float(level_pct(stats["history"], [s_norm])[0])
            ne = n_events[(loc, var)]
            series_key = f"{loc}|{var}|{sig}"
            armed = armed_all.get(series_key, "1") == "1"
            fire, armed = alert_step(armed, z, ne, self.rules, level)
            armed_updates[series_key] = "1" if armed else "0"
            docs.append({"location_id": loc, "loc_variant": var, "signal": sig, "time": t, "bin": b,
                         "S": s, "n_events": ne, "factor": factor, "S_norm": s_norm, "mu": mu,
                         "sigma": sigma, "z": z, "level_pct": level})
            if fire:
                top = sorted(contributions.items(), key=lambda kv: -kv[1])[:5]
                evidence = []
                for u, c in top:
                    urls: list[str] = []
                    if sig == "incident":
                        urls = [x for x in self.r.lrange(self.k("incurl", u), 0, 2) if x]
                    elif sig == "event":
                        ev_raw = self.r.get(self.k("ev", u))
                        for entry in json.loads(ev_raw) if ev_raw else ():
                            if entry.get("loc") == loc and entry.get("var") == var:
                                # the event's own article; entries from a snapshot have none, then its incident's
                                urls = ([entry["url"]] if entry.get("url") else
                                        [x for x in self.r.lrange(self.k("incurl", entry["incident"]), 0, 2) if x]
                                        if entry.get("incident") else [])
                                break
                    evidence.append({"unit": u, "contribution": round(c, 3),
                                     "new_urls_24h": counts[u], "sample_urls": urls})
                if sig == "count" and ne > 0:
                    ev_ids = sorted(self.r.sunion([self.k("evbin", f"{loc}|{var}", bb) for bb in bins]))[:10]
                    count_urls: list[str] = []
                    if ev_ids:
                        for ev_raw in self.r.mget([self.k("ev", e) for e in ev_ids]):
                            for entry in json.loads(ev_raw) if ev_raw else ():
                                if entry.get("loc") == loc and entry.get("var") == var and entry.get("incident"):
                                    for x in self.r.lrange(self.k("incurl", entry["incident"]), 0, 2):
                                        if x and x not in count_urls:
                                            count_urls.append(x)
                                        if len(count_urls) >= 3:
                                            break
                                if len(count_urls) >= 3:
                                    break
                            if len(count_urls) >= 3:
                                break
                    # as in the batch evidence: the window's new article URLs (s_raw), not the normalised S
                    evidence = [{"unit": "_", "contribution": round(s_raw, 3),
                                 "new_urls_24h": int(s_raw), "sample_urls": count_urls}]
                alerts.append({"location_id": loc, "loc_variant": var, "signal": sig, "time": t,
                               "z": round(z, 2), "S": round(s, 2), "n_events": ne, "level_pct": round(level, 1),
                               "rules_version": self.rules["version"], "evidence": evidence})
            if var == self.primary["loc_variant"] and sig == self.primary["signal"]:
                primary_rank.append((loc, z, level, s, ne))

        # Write MongoDB before updating Redis state / `done`: if MongoDB fails transiently,
        # the Spark micro-batch retry will re-run score() instead of silently skipping it.
        ops = [op for d in docs for op in score_store.point_updates(
            d["location_id"], d["loc_variant"], d["signal"], d["time"], d, d["mu"], d["sigma"])]
        if ops:
            self.db[score_store.COLLECTION].bulk_write(ops, ordered=True)   # create-if-missing before set
        for alert in alerts:
            self.db.alerts.replace_one({"_id": score_store.alert_id(alert)},
                                       {**alert, "_id": score_store.alert_id(alert), "source": "live"}, upsert=True)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        batch_doc = {"stamp": stamp, "time": t, "global_events": global_events, "alerts": len(alerts),
                     "processing_ms": round(1000 * (time.time() - began), 1), "scored_at": now,
                     "lag_seconds": round((now - (datetime.strptime(stamp, "%Y%m%d%H%M%S"))).total_seconds(), 1)}
        self.db.batches.update_one({"stamp": stamp}, {"$set": batch_doc}, upsert=True)

        pipe = self.r.pipeline()
        if armed_updates:
            pipe.hset(self.k("armed"), mapping=armed_updates)
        for loc, z, level, s, ne in primary_rank:
            pipe.zadd(self.k("rank:z"), {loc: 0.0 if np.isnan(z) else z})
            pipe.zadd(self.k("rank:level"), {loc: 0.0 if np.isnan(level) else level})
            pipe.hset(self.k("current", loc), mapping={"time": t.isoformat(), "z": z, "level_pct": level,
                                                       "S": s, "n_events": ne})
        for alert in alerts:
            payload = {**alert, "time": alert["time"].strftime("%Y-%m-%dT%H:%M:%SZ")}
            pipe.publish(self.k("alerts"), json.dumps(payload, default=str))
        pipe.sadd(self.k("done"), stamp)
        pipe.execute()
        if not self.last_contiguous or stamp == stamp_after(self.last_contiguous):
            self.last_contiguous = stamp
        if stamp.endswith("000000"):   # first batch of a UTC day
            self._prune(stamp)
        return batch_doc
