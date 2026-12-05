"""Offline unit tests for serving fallback (scores_day when Redis is unavailable),
/api/meta geo fields, /api/alerts time windowing, and LiveState Mongo-before-done ordering."""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import pytest
import redis

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common import score_store  # noqa: E402
from common.config import load_config  # noqa: E402
from stream.state import LiveState  # noqa: E402


class _FakeCursor(list):
    def sort(self, spec, direction=None):
        key, direction = (spec, direction) if direction is not None else spec[0]
        return _FakeCursor(sorted(self, key=lambda d: d[key], reverse=(direction < 0)))

    def limit(self, n):
        return _FakeCursor(self[:n])


class _FakeCollection:
    def __init__(self, docs=None, fail_write=False):
        self.docs = list(docs or [])
        self.fail_write = fail_write

    def create_index(self, *args, **kwargs):
        pass

    def find(self, query=None, projection=None):
        query = query or {}
        def _match(d, q):
            for k, v in q.items():
                if k == "$or":
                    if not any(_match(d, sub) for sub in v):
                        return False
                    continue
                val = d.get(k)
                if isinstance(v, dict):
                    if "$gte" in v and not (val is not None and val >= v["$gte"]):
                        return False
                    if "$lt" in v and not (val is not None and val < v["$lt"]):
                        return False
                    if "$in" in v and val not in v["$in"]:
                        return False
                    if "$nin" in v and val in v["$nin"]:
                        return False
                    if "$ne" in v and val == v["$ne"]:
                        return False
                    if "$exists" in v and ((k in d) != bool(v["$exists"])):
                        return False
                elif val != v:
                    return False
            return True
        return _FakeCursor([d for d in self.docs if _match(d, query)])

    def find_one(self, query=None, projection=None, sort=None):
        cur = self.find(query)
        if sort:
            cur = cur.sort(sort)
        return cur[0] if cur else None

    def bulk_write(self, ops, ordered=True):
        if self.fail_write:
            raise RuntimeError("transient Atlas error")
        for op in ops:
            filt = getattr(op, "_filter", None)
            doc = getattr(op, "_doc", None)
            if filt is None or doc is None:
                continue
            existing = next((d for d in self.docs if d.get("_id") == filt.get("_id")), None)
            if "$setOnInsert" in doc or "$set" in doc:
                if existing is None:
                    existing = {"_id": filt.get("_id"), **{k: (list(v) if isinstance(v, list) else v)
                                                          for k, v in doc.get("$setOnInsert", {}).items()}}
                    self.docs.append(existing)
                for k, v in doc.get("$set", {}).items():
                    if "." in k:
                        field, idx = k.split(".", 1)
                        existing.setdefault(field, [None] * 96)[int(idx)] = v
                    else:
                        existing[k] = v
            else:
                self.docs = [d for d in self.docs if d.get("_id") != filt.get("_id")]
                self.docs.append(dict(doc))

    def delete_many(self, query=None):
        if self.fail_write:
            raise RuntimeError("transient Atlas error")
        matched = {id(d) for d in self.find(query)}
        self.docs = [d for d in self.docs if id(d) not in matched]

    def delete_one(self, query=None):
        if self.fail_write:
            raise RuntimeError("transient Atlas error")
        first = next(iter(self.find(query)), None)
        if first is not None:
            self.docs = [d for d in self.docs if id(d) != id(first)]

    def replace_one(self, filt, doc, upsert=False):
        if self.fail_write:
            raise RuntimeError("transient Atlas error")
        self.docs = [d for d in self.docs if d.get("_id") != filt.get("_id")]
        self.docs.append({"_id": filt.get("_id"), **doc})

    def update_one(self, query=None, update=None, *args, **kwargs):
        if self.fail_write:
            raise RuntimeError("transient Atlas error")
        first = next(iter(self.find(query)), None)
        if first is not None and isinstance(update, dict):
            for k, v in update.get("$set", {}).items():
                first[k] = v

    def update_many(self, query, update):
        if self.fail_write:
            raise RuntimeError("transient Atlas error")
        for d in self.find(query):
            for k, v in update.get("$set", {}).items():
                d[k] = v

    def estimated_document_count(self):
        return len(self.docs)


class _FakeDB:
    def __init__(self, scores=None, alerts=None, batches=None, traffic=None, fail_write=False):
        self._cols = {
            score_store.COLLECTION: _FakeCollection(scores, fail_write=fail_write),
            "alerts": _FakeCollection(alerts, fail_write=fail_write),
            "batches": _FakeCollection(batches, fail_write=fail_write),
            "traffic": _FakeCollection(traffic, fail_write=fail_write),
            "snapshot_meta": _FakeCollection(),
            "snapshot_chunks": _FakeCollection(),
        }
        self.alerts = self._cols["alerts"]
        self.batches = self._cols["batches"]
        self.traffic = self._cols["traffic"]
        self.snapshot_meta = self._cols["snapshot_meta"]
        self.snapshot_chunks = self._cols["snapshot_chunks"]

    def __getitem__(self, name):
        return self._cols[name]


class _FakeRedis:
    def __init__(self):
        self.kv = {}
        self.hashes = {}
        self.sets = {}
        self.lists = {}
        self.zsets = {}
        self.ttls = {}
        self.published = []

    def get(self, k):
        return self.kv.get(k)

    def mget(self, keys):
        return [self.kv.get(k) for k in keys]

    def set(self, k, v, ex=None):
        self.kv[k] = str(v)
        self.ttls[k] = ex

    def incr(self, k):
        val = int(self.kv.get(k, 0)) + 1
        self.kv[k] = str(val)
        return val

    def expire(self, k, ex):
        self.ttls[k] = ex

    def delete(self, *keys):
        for k in keys:
            self.kv.pop(k, None)
            self.hashes.pop(k, None)
            self.sets.pop(k, None)
            self.lists.pop(k, None)
            self.zsets.pop(k, None)
            self.ttls.pop(k, None)

    def sismember(self, k, m):
        return m in self.sets.get(k, set())

    def scard(self, k):
        return len(self.sets.get(k, set()))

    def sadd(self, k, *members):
        s = self.sets.setdefault(k, set())
        added = sum(1 for m in members if m not in s)
        s.update(members)
        return added

    def srem(self, k, *members):
        s = self.sets.setdefault(k, set())
        for m in members:
            s.discard(m)

    def smembers(self, k):
        return set(self.sets.get(k, set()))

    def lpush(self, k, *values):
        lst = self.lists.setdefault(k, [])
        for v in values:
            lst.insert(0, str(v))
        return len(lst)

    def rpush(self, k, *values):
        lst = self.lists.setdefault(k, [])
        lst.extend(str(v) for v in values)
        return len(lst)

    def lrange(self, k, start, end):
        lst = self.lists.get(k, [])
        return lst[start:(None if end == -1 else end + 1)]

    def ltrim(self, k, start, end):
        lst = self.lists.get(k, [])
        self.lists[k] = lst[start:(None if end == -1 else end + 1)]

    def hset(self, k, field=None, value=None, mapping=None):
        h = self.hashes.setdefault(k, {})
        if mapping is not None:
            for fk, fv in mapping.items():
                h[str(fk)] = str(fv)
        elif field is not None:
            h[str(field)] = str(value)

    def hsetnx(self, k, field, value):
        h = self.hashes.setdefault(k, {})
        if str(field) not in h:
            h[str(field)] = str(value)
            return 1
        return 0

    def scan_iter(self, pattern, count=10000):
        import fnmatch
        all_keys = set(self.kv) | set(self.hashes) | set(self.sets) | set(self.lists) | set(self.zsets)
        return [k for k in sorted(all_keys) if fnmatch.fnmatchcase(k, pattern)]

    def rename(self, old, new):
        for store in (self.kv, self.hashes, self.sets, self.lists, self.zsets):
            if old in store:
                store[new] = store.pop(old)
        if old in self.ttls:
            self.ttls[new] = self.ttls.pop(old)

    def hincrby(self, k, field, amount=1):
        h = self.hashes.setdefault(k, {})
        val = int(h.get(str(field), 0)) + int(amount)
        h[str(field)] = str(val)
        return val

    def hincrbyfloat(self, k, field, amount=1.0):
        h = self.hashes.setdefault(k, {})
        val = float(h.get(str(field), 0.0)) + float(amount)
        h[str(field)] = str(val)
        return val

    def hmget(self, k, fields):
        h = self.hashes.get(k, {})
        return [h.get(str(f)) for f in fields]

    def hgetall(self, k):
        return dict(self.hashes.get(k, {}))

    def sunion(self, keys):
        out = set()
        for k in keys:
            out.update(self.sets.get(k, set()))
        return out

    def zadd(self, k, mapping):
        self.zsets.setdefault(k, {}).update(mapping)

    def zrangebyscore(self, k, min_s, max_s):
        return [m for m, sc in self.zsets.get(k, {}).items() if float(min_s) <= sc <= float(max_s)]

    def zremrangebyscore(self, k, min_s, max_s):
        z = self.zsets.get(k, {})
        for m in [m for m, sc in z.items() if float(min_s) <= sc <= float(max_s)]:
            del z[m]

    def publish(self, ch, msg):
        self.published.append((ch, msg))

    def pipeline(self, transaction=True):
        return _FakePipe(self)


class _FakePipe:
    def __init__(self, r: _FakeRedis):
        self.r = r
        self.cmds = []

    def __getattr__(self, name):
        def rec(*args, **kwargs):
            self.cmds.append((name, args, kwargs))
            return self
        return rec

    def execute(self):
        return [getattr(self.r, name)(*args, **kwargs) for name, args, kwargs in self.cmds]


def test_latest_point_finds_last_scored_slot():
    s1 = [None] * 96
    s1[5] = 2.4
    lvl = [None] * 96
    lvl[5] = 88.0
    ev = [None] * 96
    ev[5] = 3
    db = _FakeDB(scores=[
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2024, 1, 1), "mu": 1.0, "sigma": 0.7, "S_norm": s1, "level_pct": lvl, "n_events": ev},
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2024, 1, 2), "mu": 1.0, "sigma": 0.7, "S_norm": [None] * 96,
         "level_pct": [None] * 96, "n_events": [None] * 96},
    ])
    pt = score_store.latest_point(db, "bab_el_mandeb", "gazetteer", "incident")
    assert pt is not None
    assert pt["time"] == "2024-01-01T01:15:00"
    assert pt["z"] == pytest.approx((2.4 - 1.0) / 0.7)
    assert pt["level_pct"] == 88.0 and pt["n_events"] == 3


def test_serving_api_meta_ranking_fallback_and_alerts_window(monkeypatch):
    import serving.api as api

    s = [None] * 96
    s[0] = 3.1
    lvl = [None] * 96
    lvl[0] = 94.0
    ev = [None] * 96
    ev[0] = 4
    fake_db = _FakeDB(
        scores=[{"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
                 "day": datetime(2024, 1, 1), "mu": 1.0, "sigma": 0.7, "S_norm": s, "level_pct": lvl, "n_events": ev}],
        alerts=[
            {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
             "time": datetime(2023, 12, 31, 20, 0), "z": 3.2},
            {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
             "time": datetime(2023, 6, 1, 0, 0), "z": 3.1},
        ],
        traffic=[{"location_id": "bab_el_mandeb", "date": datetime(2024, 1, 1),
                  "n_total": 10.0, "smooth": None, "baseline": None, "disrupted": False}],
    )
    monkeypatch.setattr(api, "DB", fake_db)
    monkeypatch.setattr(api, "_redis_hgetall", lambda _k: {})
    monkeypatch.setattr(api, "_redis_get", lambda _k: None)

    tr = api.traffic(location="bab_el_mandeb", days=0, start=None, end=None)
    assert tr["points"] == [{"time": "2024-01-01T00:00:00Z", "transits": 10.0, "smooth": None,
                             "baseline": None, "disrupted": False}]

    meta = api.meta()
    assert all({"lat", "lon", "radius_km", "kind", "smooth_days"} <= set(loc) for loc in meta["locations"])

    rows = api.ranking()
    bab = next(r for r in rows if r["id"] == "bab_el_mandeb")
    assert bab["z"] == pytest.approx(3.0) and bab["alert_24h"] is True

    old = api.alerts(location="bab_el_mandeb", days=0, start="2023-05-01", end="2023-07-01", limit=50)
    assert len(old) == 1 and old[0]["time"] == "2023-06-01T00:00:00Z"
    st = api.status()
    assert st["latest"] == "2024-01-01T00:00:00"
    assert isinstance(st["age_seconds"], int) and st["age_seconds"] > 0

    # Long-window resampled /api/series still reports the true last 15-min point in `latest`.
    day1_s = [None] * 96
    day1_s[0] = 3.1
    day1_s[1] = 1.0  # lower than slot 0, so daily max() != last point
    day0_s = [None] * 96
    day0_s[0] = 1.0
    fake_db[score_store.COLLECTION].docs = [
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2023, 11, 1), "mu": 1.0, "sigma": 0.7, "S_norm": day0_s,
         "level_pct": [10.0] + [None] * 95, "n_events": [1] + [None] * 95},
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2024, 1, 1), "mu": 1.0, "sigma": 0.7, "S_norm": day1_s,
         "level_pct": [94.0, 25.0] + [None] * 94, "n_events": [4, 2] + [None] * 94},
    ]
    res = api.series(location="bab_el_mandeb", variant="gazetteer", signal="incident", days=0, start=None, end=None)
    assert res["resolution"] == "1h"
    assert res["points"][-1]["z"] == pytest.approx(3.0)       # resampled max
    assert res["latest"]["z"] == pytest.approx(0.0)           # true final 15-min point
    assert res["latest"]["level_pct"] == 25.0 and res["latest"]["n_events"] == 2


def test_livestate_does_not_mark_done_when_mongo_fails():
    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["location_ids"] = ["bab_el_mandeb"]
    cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] == "bab_el_mandeb"]
    cfg["series"] = [["gazetteer", "incident"]]
    r = _FakeRedis()
    db = _FakeDB(fail_write=True)
    state = LiveState(cfg, r, db, prefix="t:")
    with pytest.raises(RuntimeError, match="transient Atlas error"):
        state.score("20230801000000", 100)
    assert not r.sismember("t:done", "20230801000000")

    db.alerts.fail_write = db.batches.fail_write = db[score_store.COLLECTION].fail_write = False
    res = state.score("20230801000000", 100)
    assert not res.get("skipped") and r.sismember("t:done", "20230801000000")


def test_livestate_history_cache_loads_once_and_invalidates_on_new_snapshot(tmp_path, monkeypatch):
    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["location_ids"] = ["bab_el_mandeb"]
    cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] == "bab_el_mandeb"]
    cfg["series"] = [["gazetteer", "incident"]]
    r = _FakeRedis()
    r.set("t:bootstrap_until", "20230801234500")
    s1 = [1.0] * 96
    db = _FakeDB(scores=[
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2023, 7, 1), "mu": 1.0, "sigma": 0.7, "S_norm": [100.0] * 96,
         "level_pct": [99.0] * 96, "n_events": [9] * 96},
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2023, 8, 1), "mu": 1.0, "sigma": 0.7, "S_norm": s1,
         "level_pct": [50.0] * 96, "n_events": [1] * 96},
    ])

    calls = []
    orig_read = score_store.read_history

    def tracked_read(*args, **kwargs):
        calls.append(args[4:])  # (since, until)
        return orig_read(*args, **kwargs)

    monkeypatch.setattr(score_store, "read_history", tracked_read)

    # First run: reads only from self.origin (ignoring pre-origin 2023-07-01) and caches locally.
    st1 = LiveState(cfg, r, db, prefix="t:", history_cache_dir=tmp_path)
    st1._day_stats(datetime(2023, 8, 2), ("bab_el_mandeb", "gazetteer", "incident"))
    assert calls == [(datetime(2023, 8, 1), datetime(2023, 8, 2))]
    assert (st1._history[("bab_el_mandeb", "gazetteer", "incident")][0] == 1.0).all()

    # Second run (same day, same snapshot): zero MongoDB history queries.
    st2 = LiveState(cfg, r, db, prefix="t:", history_cache_dir=tmp_path)
    st2._day_stats(datetime(2023, 8, 2), ("bab_el_mandeb", "gazetteer", "incident"))
    assert len(calls) == 1

    # Next UTC day: incremental read ONLY from 2023-08-02..2023-08-03.
    st2._day_stats(datetime(2023, 8, 3), ("bab_el_mandeb", "gazetteer", "incident"))
    assert calls[-1] == (datetime(2023, 8, 2), datetime(2023, 8, 3))

    # New snapshot bootstrap_until: invalidates cache and reloads cleanly.
    r.set("t:bootstrap_until", "20230802234500")
    st3 = LiveState(cfg, r, db, prefix="t:", history_cache_dir=tmp_path)
    st3._day_stats(datetime(2023, 8, 3), ("bab_el_mandeb", "gazetteer", "incident"))
    assert calls[-1] == (datetime(2023, 8, 1), datetime(2023, 8, 3))


def test_archiver_writes_canonical_parquet_on_marker(tmp_path):
    import pandas as pd
    from live.archiver import BatchArchiver

    arch = BatchArchiver(tmp_path)
    ev_row = {c: "1" for c in arch.__class__.__module__ and [
        "GLOBALEVENTID", "SQLDATE", "Actor1Code", "Actor1Name", "Actor2Code", "Actor2Name",
        "IsRootEvent", "EventCode", "EventBaseCode", "EventRootCode", "QuadClass", "GoldsteinScale",
        "NumMentions", "NumSources", "NumArticles", "AvgTone",
        "ActionGeo_Type", "ActionGeo_FullName", "ActionGeo_CountryCode", "ActionGeo_ADM1Code",
        "ActionGeo_Lat", "ActionGeo_Long", "ActionGeo_FeatureID", "DATEADDED", "SOURCEURL",
    ]}
    mn_row = {c: "1" for c in [
        "GLOBALEVENTID", "EventTimeDate", "MentionTimeDate", "MentionType", "MentionSourceName",
        "MentionIdentifier", "Confidence", "MentionDocTone",
    ]}
    assert not arch.handle({"kind": "events", "stamp": "20240101001500", "stream": "english", "chunk": 0, "n_chunks": 1, "rows": [ev_row]})
    # Re-delivered chunk 0 must overwrite rather than duplicate rows.
    assert not arch.handle({"kind": "events", "stamp": "20240101001500", "stream": "english", "chunk": 0, "n_chunks": 1, "rows": [ev_row]})
    assert not arch.handle({"kind": "mentions", "stamp": "20240101001500", "stream": "english", "chunk": 0, "n_chunks": 1, "rows": [mn_row]})
    assert not (tmp_path / "canonical").exists()
    assert arch.handle({"kind": "marker", "stamp": "20240101001500", "streams": ["english"], "missing": []})

    ev_pq = tmp_path / "canonical" / "gdelt_events" / "stream=english" / "dt=2024-01-01" / "batch_20240101001500.parquet"
    mn_pq = tmp_path / "canonical" / "gdelt_mentions" / "stream=english" / "dt=2024-01-01" / "batch_20240101001500.parquet"
    cnt_pq = tmp_path / "counts" / "gdelt_events" / "stream=english" / "dt=2024-01-01" / "batch_20240101001500.parquet"
    assert len(pd.read_parquet(ev_pq)) == 1
    assert len(pd.read_parquet(mn_pq)) == 1
    assert pd.read_parquet(cnt_pq).iloc[0]["rows"] == 1

    # Missing chunk out of n_chunks=2 must raise instead of committing partial data.
    assert not arch.handle({"kind": "events", "stamp": "20240101004500", "stream": "english", "chunk": 0, "n_chunks": 2, "rows": [ev_row]})
    assert not arch.handle({"kind": "mentions", "stamp": "20240101004500", "stream": "english", "chunk": 0, "n_chunks": 1, "rows": [mn_row]})
    with pytest.raises(RuntimeError, match="incomplete events chunks"):
        arch.handle({"kind": "marker", "stamp": "20240101004500", "streams": ["english"], "missing": []})

    # Empty batch keeps string schema compatible with non-empty Parquet files.
    assert not arch.handle({"kind": "events", "stamp": "20240101003000", "stream": "english", "chunk": 0, "n_chunks": 1, "rows": []})
    assert not arch.handle({"kind": "mentions", "stamp": "20240101003000", "stream": "english", "chunk": 0, "n_chunks": 1, "rows": []})
    assert arch.handle({"kind": "marker", "stamp": "20240101003000", "streams": ["english"], "missing": ["english.export"]})
    empty_pq = tmp_path / "canonical" / "gdelt_events" / "stream=english" / "dt=2024-01-01" / "batch_20240101003000.parquet"
    combined = pd.concat([pd.read_parquet(ev_pq), pd.read_parquet(empty_pq)], ignore_index=True)
    assert len(combined) == 1 and str(pd.read_parquet(empty_pq)["GLOBALEVENTID"].dtype) == "string"


def test_livestate_replay_and_window_bins_and_bootstrap_retraction():
    import json
    from datetime import timezone
    from types import SimpleNamespace
    from batch.bootstrap_live import RedisSink, emit, publish_alerts

    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["location_ids"] = ["bab_el_mandeb"]
    cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] == "bab_el_mandeb"]
    cfg["series"] = [["gazetteer", "incident"]]
    cfg["rules"] = {**cfg["rules"], "window_hours": 1}

    r = _FakeRedis()
    db = _FakeDB()
    state = LiveState(cfg, r, db, prefix="t:")
    assert state.window_bins == 4

    t1 = int(datetime(2023, 8, 1, 0, 0, tzinfo=timezone.utc).timestamp())
    t2 = int(datetime(2023, 8, 1, 7, 0, tzinfo=timezone.utc).timestamp())  # > 6h incident gap -> seq #2
    rows = [
        {"event_id": 101, "location_id": "bab_el_mandeb", "loc_variant": "gazetteer",
         "added_epoch": t1, "weight": 2.0, "EventRootCode": "19", "Actor1Code": "A", "Actor2Code": "B",
         "SOURCEURL": "https://example.com/1"},
        {"event_id": 102, "location_id": "bab_el_mandeb", "loc_variant": "gazetteer",
         "added_epoch": t2, "weight": 3.0, "EventRootCode": "19", "Actor1Code": "A", "Actor2Code": "B",
         "SOURCEURL": "https://example.com/2"},
    ]
    state.apply_events(rows)
    ev102_first = json.loads(r.get("t:ev:102"))
    # Replaying apply_events for the same rows must not bump event 102 from :2 to :3.
    state.apply_events(rows)
    ev102_second = json.loads(r.get("t:ev:102"))
    assert ev102_first == ev102_second and ev102_second[0]["incident"].endswith(f"#{t1}:2")
    # inc:{key} is never given a TTL so sequence numbers stay monotonic across quiet spells.
    assert "t:inc:bab_el_mandeb|gazetteer|19|A~B" not in r.ttls

    # bootstrap_live.emit(..., ttl=None) stores shared weights without a key TTL.
    class _FakeSparkDF:
        def __init__(self, items):
            self.items = items

        def toLocalIterator(self):
            return iter(self.items)

    sink = RedisSink(r, "t:")
    emit(_FakeSparkDF([{"key": "w:bab_el_mandeb|gazetteer|incident", "field": "e1", "value": "1.5"}]),
         sink, "hset", ttl=None)
    assert r.hgetall("t:w:bab_el_mandeb|gazetteer|incident") == {"e1": "1.5"}
    assert r.ttls.get("t:w:bab_el_mandeb|gazetteer|incident") is None

    # publish_alerts retracts invalidated alerts in [since, end) while preserving outside ones.
    keep_doc = {
        "_id": "bab_el_mandeb|gazetteer|incident|2023-08-02T00:00:00",
        "location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
        "time": datetime(2023, 8, 2, 0, 0), "z": 3.5, "rules_version": "v2", "source": "batch",
    }
    stale_doc = {
        "_id": "bab_el_mandeb|gazetteer|incident|2023-08-03T00:00:00",
        "location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
        "time": datetime(2023, 8, 3, 0, 0), "z": 3.2, "rules_version": "v2", "source": "batch",
    }
    outside_doc = {
        "_id": "bab_el_mandeb|gazetteer|incident|2023-07-15T00:00:00",
        "location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
        "time": datetime(2023, 7, 15, 0, 0), "z": 3.1, "rules_version": "v2", "source": "batch",
    }
    db.alerts.docs.extend([keep_doc, stale_doc, outside_doc])

    class _Row:
        def __init__(self, d):
            self._d = d

        def asDict(self):
            return dict(self._d)

    epoch_keep = int(datetime(2023, 8, 2, 0, 0, tzinfo=timezone.utc).timestamp())
    alerts_df = _FakeSparkDF([_Row({"location_id": "bab_el_mandeb", "loc_variant": "gazetteer",
                                    "signal": "incident", "time_epoch": epoch_keep, "z": 3.5})])
    publish_alerts(alerts_df, db, "v2", ["bab_el_mandeb"], [("gazetteer", "incident")],
                   datetime(2023, 8, 1, 0, 0), datetime(2023, 8, 5, 0, 0))
    ids = {d["_id"] for d in db.alerts.docs}
    assert keep_doc["_id"] in ids and outside_doc["_id"] in ids
    assert stale_doc["_id"] not in ids


def test_incident_no_stale_weight_and_zero_global_and_split_staging_and_snapshot_safety(tmp_path, monkeypatch):
    import json
    import zlib
    from datetime import timedelta, timezone
    import numpy as np
    from live.load_snapshot import load_snapshot

    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["location_ids"] = ["bab_el_mandeb"]
    cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] == "bab_el_mandeb"]
    cfg["series"] = [["gazetteer", "incident"]]

    r = _FakeRedis()
    db = _FakeDB()
    # Pre-seed an old `#1` incident weight (0.9) and zero global counts on Day 1.
    r.hset("t:w:bab_el_mandeb|gazetteer|incident", "bab_el_mandeb|gazetteer|19|A~B#1", "0.9")
    for b in range(96):
        r.hset("t:global_rolling", str(b), "0.0")
        r.hset("t:global", str(b), "0")

    state = LiveState(cfg, r, db, prefix="t:", history_cache_dir=tmp_path)
    t_new = int(datetime(2023, 8, 2, 0, 0, tzinfo=timezone.utc).timestamp())
    # Stage two same-timestamp events across simulated Spark triggers (higher ID first in trigger 0):
    state.stage_batch("20230802000000", [{
        "event_id": 202, "location_id": "bab_el_mandeb", "loc_variant": "gazetteer",
        "added_epoch": t_new, "weight": 0.9, "EventRootCode": "19", "Actor1Code": "A", "Actor2Code": "B",
        "SOURCEURL": "https://example.com/high",
    }], [])
    # Mentions in trigger 1 must see staged event_id 202 as registered before marker arrives.
    assert 202 in state.registered([202, 999])
    tied_rows, _ = state.pop_staged("20230802000000", [{
        "event_id": 201, "location_id": "bab_el_mandeb", "loc_variant": "gazetteer",
        "added_epoch": t_new, "weight": 1.0, "EventRootCode": "19", "Actor1Code": "A", "Actor2Code": "B",
        "SOURCEURL": "https://example.com/low",
    }], [])
    state.apply_events(tied_rows)
    state.apply_mentions("20230802000000", [(202, "https://example.com/u1")])
    state.clear_staged("20230802000000", [row["event_id"] for row in tied_rows])

    # Event 201 (lower ID) must win incident weight 1.0, AND must NOT collide with pre-seeded `#1` (0.9).
    ev202 = json.loads(r.get("t:ev:202"))
    assert ev202[0]["iw"] == 1.0 and ev202[0]["incident"] != "bab_el_mandeb|gazetteer|19|A~B#1"

    # score() with reference==0 uses factor=1.0 cleanly (no ZeroDivisionError) and never HGETALLs `w:`.
    hgetall_keys = []
    orig_hgetall = r.hgetall
    def tracked_hgetall(k):
        hgetall_keys.append(k)
        return orig_hgetall(k)
    monkeypatch.setattr(r, "hgetall", tracked_hgetall)
    res = state.score("20230802000000", 1)
    assert not any(k.startswith("t:w:") for k in hgetall_keys)
    pt = score_store.latest_point(db, "bab_el_mandeb", "gazetteer", "incident")
    assert pt is not None and pt["S_norm"] == pytest.approx(round(float(np.log1p(1)), 9))

    # Same `bootstrap_until`, different `bootstrap_id`: local history cache must invalidate cleanly.
    db[score_store.COLLECTION].docs.append({
        "location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
        "day": datetime(2023, 8, 1), "mu": 1.0, "sigma": 0.7, "S_norm": [8.0] * 96,
        "level_pct": [50.0] * 96, "n_events": [1] * 96,
    })
    r2 = _FakeRedis()
    r2.set("t2:bootstrap_until", "20230801234500")
    r2.set("t2:bootstrap_id", "snap_v1")
    st_a = LiveState(cfg, r2, db, prefix="t2:", history_cache_dir=tmp_path)
    st_a._day_stats(datetime(2023, 8, 2), ("bab_el_mandeb", "gazetteer", "incident"))
    assert st_a._history[("bab_el_mandeb", "gazetteer", "incident")][0][0] == 8.0

    # Mutate day doc in MongoDB and publish new snapshot_id with same bootstrap_until:
    db[score_store.COLLECTION].docs[-1]["S_norm"] = [2.0] * 96
    r2.set("t2:bootstrap_id", "snap_v2")
    st_b = LiveState(cfg, r2, db, prefix="t2:", history_cache_dir=tmp_path)
    st_b._day_stats(datetime(2023, 8, 2), ("bab_el_mandeb", "gazetteer", "incident"))
    assert st_b._history[("bab_el_mandeb", "gazetteer", "incident")][0][0] == 2.0

    # Atomic snapshot loader: failed chunk download must leave existing Redis keys intact.
    r_snap = _FakeRedis()
    r_snap.set("keep:bootstrap_until", "20230801234500")
    r_snap.sadd("keep:done", "20230801234500")
    chunk0 = zlib.compress(b'["set","bootstrap_until","20230802234500",null]\n')
    chunk1 = zlib.compress(b'["set","bootstrap_id","new_sid",null]\n')
    db.snapshot_meta.docs = [{
        "_id": "current", "sid": "s1", "until": "20230802234500", "chunks": 2, "ops": 2,
        "bytes": len(chunk0) + len(chunk1), "created_at": datetime(2023, 8, 3), "config_yaml": "period: {}\n",
    }]
    db.snapshot_chunks.docs = [{"_id": "s1:00000", "sid": "s1", "i": 0, "data": chunk0}]
    cfg_out = tmp_path / "run" / "config.yaml"
    with pytest.raises(RuntimeError, match="missing chunk 1"):
        load_snapshot(db, r_snap, "keep:", cfg_out)
    assert r_snap.get("keep:bootstrap_until") == "20230801234500"
    assert r_snap.sismember("keep:done", "20230801234500") and not cfg_out.exists()

    # Once all chunks are present, load_snapshot swaps cleanly and leaves no staging keys.
    db.snapshot_chunks.docs.append({"_id": "s1:00001", "sid": "s1", "i": 1, "data": chunk1})
    meta = load_snapshot(db, r_snap, "keep:", cfg_out)
    assert meta["sid"] == "s1" and r_snap.get("keep:bootstrap_until") == "20230802234500"
    assert r_snap.get("keep:bootstrap_id") == "new_sid"
    assert not r_snap.sismember("keep:done", "20230801234500")
    assert not r_snap.scan_iter("__stage:*")


def test_bootstrap_live_rejects_out_of_range_publish_since_and_replace_mix(tmp_path, monkeypatch):
    import yaml
    from batch import bootstrap_live

    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["period"] = {"start": "2026-11-01", "end": "2026-11-30"}
    cfg_path = tmp_path / "cfg.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg))

    for extra in (["--publish-since", "2026-10-01"],
                  ["--publish-since", "2026-11-15T12:00:00"],
                  ["--publish-since", "2026-11-15", "--replace-version"]):
        monkeypatch.setattr(sys, "argv", [
            "bootstrap_live.py", "--config", str(cfg_path),
            "--batch-out", str(tmp_path), "--mentions", str(tmp_path), "--counts", str(tmp_path), *extra,
        ])
        with pytest.raises(SystemExit):
            bootstrap_live.main()


def test_load_snapshot_rollback_on_rename_failure_and_concurrent_saves(tmp_path, monkeypatch):
    import zlib
    from live.load_snapshot import load_snapshot
    from stream.snapshot import SnapshotSink

    # 1. Rollback if second rename into live prefix fails.
    r = _FakeRedis()
    r.set("keep:bootstrap_until", "20230801234500")
    r.sadd("keep:done", "20230801234500")
    cfg_out = tmp_path / "live_cfg.yaml"
    cfg_out.write_text("old: true\n")
    chunk = zlib.compress(b'["set","bootstrap_until","20230802234500",null]\n'
                          b'["set","bootstrap_id","new_sid",null]\n')
    db = _FakeDB()
    db.snapshot_meta.docs = [{
        "_id": "current", "sid": "s2", "until": "20230802234500", "chunks": 1, "ops": 2,
        "bytes": len(chunk), "created_at": datetime(2023, 8, 3), "config_yaml": "old: false\n",
    }]
    db.snapshot_chunks.docs = [{"_id": "s2:00000", "sid": "s2", "i": 0, "data": chunk}]

    orig_rename = r.rename
    live_renames = 0

    def flaky_rename(old, new):
        nonlocal live_renames
        if new.startswith("keep:"):
            live_renames += 1
            if live_renames == 2:
                raise RuntimeError("injected rename failure")
        return orig_rename(old, new)

    monkeypatch.setattr(r, "rename", flaky_rename)
    with pytest.raises(RuntimeError, match="injected rename failure"):
        load_snapshot(db, r, "keep:", cfg_out)
    assert r.get("keep:bootstrap_until") == "20230801234500"
    assert r.sismember("keep:done", "20230801234500")
    assert cfg_out.read_text() == "old: true\n"
    assert not r.scan_iter("__stage:*") and not r.scan_iter("__backup:*")

    # 2. Overlapping SnapshotSink.save() must not wipe each other's chunks.
    db2 = _FakeDB()
    sa, sb = SnapshotSink(), SnapshotSink()
    sa.add("set", "k", "a")
    sb.add("set", "k", "b")
    meta_a = sa.save(db2, "20230801234500", "a: 1\n")
    meta_b = sb.save(db2, "20230802234500", "b: 2\n")
    active_chunks = [c for c in db2.snapshot_chunks.docs if c["sid"] == meta_b["sid"]]
    assert len(active_chunks) == meta_b["chunks"] and db2.snapshot_meta.docs[0]["sid"] == meta_b["sid"]
    # Retired chunks of A are preserved during grace window for concurrent readers.
    assert any(c["sid"] == meta_a["sid"] and "retired_at" in c for c in db2.snapshot_chunks.docs)


def test_verify_complete_and_scoring_fingerprint():
    from batch.bootstrap_live import scoring_fingerprint

    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["location_ids"] = ["bab_el_mandeb"]
    cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] == "bab_el_mandeb"]
    cfg["series"] = [["gazetteer", "incident"]]
    r = _FakeRedis()
    state = LiveState(cfg, r, _FakeDB(), prefix="c:")

    # Marker alone without events/mentions chunks must fail completeness verification.
    with pytest.raises(RuntimeError, match="incomplete Kafka batch"):
        state.verify_complete("20230802000000", ["english"], {})

    # Staged events + current micro-batch mentions passes verification cleanly.
    state.stage_batch("20230802000000", [], [], {("events", "english"): ({0}, 1)})
    state.verify_complete("20230802000000", ["english"], {("mentions", "english"): ({0}, 1)})

    # Changing a location coordinate/radius must change scoring_fingerprint even when rules.version stays same.
    fp1 = scoring_fingerprint(cfg, ["english"], [("gazetteer", "incident")])
    cfg_moved = {**cfg, "locations": [{**cfg["locations"][0], "radius_km": cfg["locations"][0]["radius_km"] + 5}]}
    fp2 = scoring_fingerprint(cfg_moved, ["english"], [("gazetteer", "incident")])
    assert fp1 != fp2


def test_livestate_gap_guard_and_utc_z_pubsub_and_config_replace_rollback(tmp_path, monkeypatch):
    import json
    import zlib
    from pathlib import Path
    from live.load_snapshot import load_snapshot

    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["location_ids"] = ["bab_el_mandeb"]
    cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] == "bab_el_mandeb"]
    cfg["series"] = [["gazetteer", "incident"]]
    cfg["rules"] = {**cfg["rules"], "baseline_days": 1, "baseline_exclude_hours": 0, "alert_z": 1.0, "sigma_floor": 0.1}

    r = _FakeRedis()
    r.set("g:bootstrap_until", "20230801234500")
    db = _FakeDB(scores=[
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2023, 8, 1), "mu": 0.0, "sigma": 0.1, "S_norm": [0.0] * 96,
         "level_pct": [0.0] * 96, "n_events": [0] * 96},
    ])
    for b in range(96):
        r.hset("g:global_rolling", str(b), "10.0")

    st = LiveState(cfg, r, db, prefix="g:")
    # Skipping 20230802000000 and jumping to 00:15 must fail loudly.
    with pytest.raises(RuntimeError, match="missing batch 20230802000000"):
        st.score("20230802001500", 10)
    assert not r.sismember("g:done", "20230802001500")

    # Scoring 00:00 with an alert must emit UTC 'Z' in the Redis pub/sub message.
    st.r.hset("g:win:bab_el_mandeb|gazetteer|incident:96", "u1", "5")
    st.r.hset("g:w:bab_el_mandeb|gazetteer|incident", "u1", "2.0")
    st.r.sadd("g:evbin:bab_el_mandeb|gazetteer:96", "1", "2", "3")
    st.score("20230802000000", 10)
    assert r.published and json.loads(r.published[-1][1])["time"] == "2023-08-02T00:00:00Z"

    # Config file replace failure in load_snapshot must also roll back Redis keys cleanly.
    r2 = _FakeRedis()
    r2.set("k:bootstrap_until", "20230801234500")
    cfg_out = tmp_path / "cfg.yaml"
    cfg_out.write_text("old: true\n")
    chunk = zlib.compress(b'["set","bootstrap_until","20230802234500",null]\n')
    db.snapshot_meta.docs = [{
        "_id": "current", "sid": "s9", "until": "20230802234500", "chunks": 1, "ops": 1,
        "bytes": len(chunk), "created_at": datetime(2023, 8, 3), "config_yaml": "new: true\n",
    }]
    db.snapshot_chunks.docs = [{"_id": "s9:00000", "sid": "s9", "i": 0, "data": chunk}]

    orig_replace = Path.replace
    def fail_cfg_replace(self, target):
        if Path(target) == cfg_out:
            raise OSError("disk full")
        return orig_replace(self, target)

    monkeypatch.setattr(Path, "replace", fail_cfg_replace)
    with pytest.raises(OSError, match="disk full"):
        load_snapshot(db, r2, "k:", cfg_out)
    assert r2.get("k:bootstrap_until") == "20230801234500" and cfg_out.read_text() == "old: true\n"

    # Bad ISO date in /api/series raises 400 HTTPException cleanly, and latest_point scans past >2 empty days.
    import serving.api as api
    from fastapi import HTTPException
    monkeypatch.setattr(api, "DB", db)
    with pytest.raises(HTTPException) as exc:
        api.series(location="bab_el_mandeb", start="not-a-date", end=None)
    assert exc.value.status_code == 400

    empty_days = [
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2023, 8, d), "mu": 0.0, "sigma": 0.1, "S_norm": [None] * 96,
         "level_pct": [None] * 96, "n_events": [None] * 96}
        for d in (3, 4, 5)
    ]
    db[score_store.COLLECTION].docs.extend(empty_days)
    pt2 = score_store.latest_point(db, "bab_el_mandeb", "gazetteer", "incident")
    assert pt2 is not None and pt2["time"] == "2023-08-02T00:00:00"


def test_bootstrap_live_legacy_fingerprint_and_empty_db_incremental_check(tmp_path, monkeypatch):
    import yaml
    from pymongo import MongoClient
    from batch import bootstrap_live

    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["location_ids"] = ["bab_el_mandeb"]
    cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] == "bab_el_mandeb"]
    cfg["series"] = [["gazetteer", "incident"]]
    cfg["period"] = {"start": "2026-11-01", "end": "2026-11-30"}
    cfg_path = tmp_path / "cfg.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg))

    legacy_cfg = {**cfg, "locations": [{**cfg["locations"][0], "radius_km": 999}]}
    fake_db = _FakeDB()

    class _FakeClient:
        def __init__(self, *_a, **_kw):
            pass

        def __getitem__(self, _name):
            return fake_db

    monkeypatch.setattr(MongoClient, "__new__", classmethod(lambda cls, *a, **kw: _FakeClient()))

    # Empty DB refuses --publish-since.
    monkeypatch.setattr(sys, "argv", [
        "bootstrap_live.py", "--target", "snapshot", "--config", str(cfg_path),
        "--batch-out", str(tmp_path), "--mentions", str(tmp_path), "--counts", str(tmp_path),
        "--publish-since", "2026-11-15",
    ])
    with pytest.raises(SystemExit):
        bootstrap_live.main()


def test_handler_rejects_gap_before_mutating_redis():
    from stream.scorer import Handler

    def _run(out_of_order_first: bool) -> float:
        cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
        cfg["location_ids"] = ["bab_el_mandeb"]
        cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] == "bab_el_mandeb"]
        cfg["series"] = [["gazetteer", "incident"]]
        cfg["rules"] = {**cfg["rules"], "baseline_days": 1, "baseline_exclude_hours": 0,
                        "alert_z": 1.0, "sigma_floor": 0.1}

        r = _FakeRedis()
        r.set("g:bootstrap_until", "20230801234500")
        db = _FakeDB(scores=[
            {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
             "day": datetime(2023, 8, 1), "mu": 0.0, "sigma": 0.1, "S_norm": [0.0] * 96,
             "level_pct": [0.0] * 96, "n_events": [0] * 96},
        ])
        for b in range(96):
            r.hset("g:global_rolling", str(b), "10.0")

        handler = Handler.__new__(Handler)
        handler.config = cfg
        handler.state = LiveState(cfg, r, db, prefix="g:")
        handler.rules = cfg["rules"]
        handler.streams = ["english"]
        handler.scored = 0

        tied_00 = [{"event_id": 10, "location_id": "bab_el_mandeb", "loc_variant": "gazetteer",
                    "weight": 1.0, "EventRootCode": "14", "Actor1Code": "", "Actor2Code": "",
                    "SOURCEURL": "https://a.example/0", "added_epoch": 1690934400}]
        mn_00 = [(10, "https://a.example/0")]
        ev_meta_00 = {("events", "english"): ({0}, 1)}
        mn_meta_00 = {("mentions", "english"): ({0}, 1)}

        tied_15 = [{"event_id": 11, "location_id": "bab_el_mandeb", "loc_variant": "gazetteer",
                    "weight": 5.0, "EventRootCode": "14", "Actor1Code": "", "Actor2Code": "",
                    "SOURCEURL": "https://a.example/1", "added_epoch": 1690935300}]
        mn_15 = [(11, "https://a.example/1")]
        ev_meta_15 = {("events", "english"): ({0}, 1)}
        mn_meta_15 = {("mentions", "english"): ({0}, 1)}

        if out_of_order_first:
            with pytest.raises(RuntimeError, match="missing batch 20230802000000"):
                handler.apply_microbatch(
                    1,
                    {"20230802001500": tied_15},
                    {"20230802001500": mn_15},
                    {"20230802001500": 10},
                    {"20230802001500": ["events|20230802001500|english|0"]},
                    {"20230802001500": ["mentions|20230802001500|english|0"]},
                    {"20230802001500": ev_meta_15},
                    {"20230802001500": mn_meta_15},
                )
            assert not r.hgetall("g:ev:11")
            assert not r.hgetall("g:w:bab_el_mandeb|gazetteer|incident")
            assert not r.smembers("g:applied")

        handler.apply_microbatch(
            2,
            {"20230802000000": tied_00},
            {"20230802000000": mn_00},
            {"20230802000000": 10},
            {"20230802000000": ["events|20230802000000|english|0"]},
            {"20230802000000": ["mentions|20230802000000|english|0"]},
            {"20230802000000": ev_meta_00},
            {"20230802000000": mn_meta_00},
        )
        return db[score_store.COLLECTION].find_one(
            {"location_id": "bab_el_mandeb", "day": datetime(2023, 8, 2)}
        )["S_norm"][0]

    assert _run(out_of_order_first=True) == pytest.approx(_run(out_of_order_first=False), rel=0, abs=1e-12)


def test_bootstrap_live_unfinished_day_partial_since_and_publish_lock(tmp_path, monkeypatch):
    from datetime import timedelta, timezone
    import yaml
    from pymongo import MongoClient
    from batch import bootstrap_live
    from stream.snapshot import SnapshotSink

    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["location_ids"] = ["bab_el_mandeb", "suez"]
    cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] in ("bab_el_mandeb", "suez")]
    cfg["series"] = [["gazetteer", "incident"]]
    today_str = datetime.now(timezone.utc).date().isoformat()
    cfg["period"] = {"start": "2026-11-01", "end": today_str}
    cfg_path = tmp_path / "cfg_today.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg))

    fake_db = _FakeDB()

    class _FakeClient:
        def __init__(self, *_a, **_kw):
            pass

        def __getitem__(self, _name):
            return fake_db

    monkeypatch.setattr(MongoClient, "__new__", classmethod(lambda cls, *a, **kw: _FakeClient()))
    monkeypatch.setattr(sys, "argv", [
        "bootstrap_live.py", "--target", "snapshot", "--config", str(cfg_path),
        "--batch-out", str(tmp_path), "--mentions", str(tmp_path), "--counts", str(tmp_path),
    ])
    with pytest.raises(SystemExit, match="unfinished UTC day"):
        bootstrap_live.main()

    # Partial prev_day (missing 2nd location or all-None S_norm) and gap between until and since must exit cleanly.
    cfg["period"] = {"start": "2026-11-01", "end": "2026-11-30"}
    cfg_path.write_text(yaml.safe_dump(cfg))
    streams = ["english"]
    series = [("gazetteer", "incident")]
    fp = bootstrap_live.scoring_fingerprint(cfg, streams, series)
    fake_db.snapshot_meta.docs = [{
        "_id": "current", "sid": "ok1", "until": "20261110234500",
        "rules_version": cfg["rules"]["version"], "config_fingerprint": fp,
    }]
    monkeypatch.setattr(sys, "argv", [
        "bootstrap_live.py", "--target", "snapshot", "--config", str(cfg_path),
        "--batch-out", str(tmp_path), "--mentions", str(tmp_path), "--counts", str(tmp_path),
        "--publish-since", "2026-11-15",
    ])
    with pytest.raises(SystemExit, match="gap before --publish-since"):
        bootstrap_live.main()

    fake_db.snapshot_meta.docs[0]["until"] = "20261114120000"
    with pytest.raises(SystemExit, match="gap before --publish-since"):
        bootstrap_live.main()

    fake_db.snapshot_meta.docs[0]["until"] = "20261130234500"
    fake_db[score_store.COLLECTION].docs = [
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2026, 11, 1), "S_norm": [0.1] + [None] * 95},
        {"location_id": "suez", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2026, 11, 1), "S_norm": [0.1] + [None] * 95},
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2026, 11, 14), "S_norm": [0.2] + [None] * 95},
        {"location_id": "suez", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2026, 11, 14), "S_norm": [None] * 96},
    ]
    with pytest.raises(SystemExit, match="missing complete history on 2026-11-14"):
        bootstrap_live.main()

    # Replace-version lease lock + superseded cleanup safety.
    lock_db = _FakeDB()
    bootstrap_live.acquire_publish_lock(lock_db, "taskA", cfg["rules"]["version"], fp, "db", ttl_minutes=30)
    with pytest.raises(SystemExit, match="active publish lock"):
        bootstrap_live.acquire_publish_lock(lock_db, "taskB", cfg["rules"]["version"], fp, "db", ttl_minutes=30)

    # Simulate A's lock expiring and B taking over and finishing.
    lock_db.snapshot_meta.find_one({"_id": "publish_lock"})["expires_at"] = (
        datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=1)
    )
    bootstrap_live.acquire_publish_lock(lock_db, "taskB", cfg["rules"]["version"], fp, "db", ttl_minutes=30)
    lock_db[score_store.COLLECTION].docs = [{"_id": "b_score", "publish_id": "taskB"}]
    lock_db.alerts.docs = [{"_id": "b_alert", "publish_id": "taskB"}]
    lock_db.snapshot_meta.replace_one({"_id": "current"}, {"sid": "b", "publish_id": "taskB"}, upsert=True)
    with pytest.raises(RuntimeError, match="publish lock lost"):
        bootstrap_live.finalize_replace_cleanup(lock_db, "taskA")
    assert len(lock_db[score_store.COLLECTION].docs) == 1 and len(lock_db.alerts.docs) == 1
    bootstrap_live.finalize_replace_cleanup(lock_db, "taskB")
    assert lock_db.snapshot_meta.find_one({"_id": "publish_lock"}) is None

    # Non-replace snapshot lock renewal + release safety.
    normal_db = _FakeDB()
    bootstrap_live.acquire_publish_lock(normal_db, "pub:normal1", cfg["rules"]["version"], fp, "db", ttl_minutes=30)
    normal_db.snapshot_meta.find_one({"_id": "publish_lock"})["expires_at"] = (
        datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=1)
    )
    bootstrap_live.verify_publish_ownership(normal_db, "pub:normal1", renew_minutes=30)
    assert normal_db.snapshot_meta.find_one({"_id": "publish_lock"})["expires_at"] > (
        datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=20)
    )
    bootstrap_live.release_publish_lock(normal_db, "pub:normal1")
    assert normal_db.snapshot_meta.find_one({"_id": "publish_lock"}) is None

    # Old (>1 day) retired snapshot chunks still keep their grace_seconds window.
    chunk_db = _FakeDB()
    s1 = SnapshotSink()
    s1.add("set", "bootstrap_until", "20261101234500")
    m1 = s1.save(chunk_db, "20261101234500", "old: true\n")
    chunk_db.snapshot_chunks.docs[0]["created_at"] = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=3)
    s2 = SnapshotSink()
    s2.add("set", "bootstrap_until", "20261102234500")
    s2.save(chunk_db, "20261102234500", "new: true\n", grace_seconds=600)
    assert any(d["sid"] == m1["sid"] for d in chunk_db.snapshot_chunks.docs)
    s3 = SnapshotSink()
    s3.add("set", "bootstrap_until", "20261103234500")
    s3.save(chunk_db, "20261103234500", "newest: true\n", grace_seconds=0)
    assert not any(d["sid"] == m1["sid"] for d in chunk_db.snapshot_chunks.docs)


def test_ingest_spark_rejects_unfinished_day_and_sets_dynamic_mode(tmp_path, monkeypatch):
    from datetime import timezone
    from batch import ingest_spark

    today_str = datetime.now(timezone.utc).date().isoformat()
    monkeypatch.setattr(sys, "argv", [
        "ingest_spark.py", "--start", "2026-11-01", "--end", today_str, "--out", str(tmp_path),
    ])
    with pytest.raises(SystemExit, match="unfinished UTC date"):
        ingest_spark.main()

    events_seen = []

    class _FakeConf:
        def set(self, k, v):
            events_seen.append(("conf", k, v))

    class _FakeSC:
        defaultParallelism = 4

        def parallelize(self, jobs, tasks):
            raise RuntimeError(f"parallelized:{len(jobs)}:{tasks}")

    class _FakeSpark:
        conf = _FakeConf()
        sparkContext = _FakeSC()

    monkeypatch.setattr(ingest_spark, "build_session", lambda *_a: _FakeSpark())
    monkeypatch.setattr(sys, "argv", [
        "ingest_spark.py", "--start", "2026-11-01", "--end", "2026-11-01", "--out", str(tmp_path),
    ])
    with pytest.raises(RuntimeError, match="parallelized:"):
        ingest_spark.main()
    assert ("conf", "spark.sql.sources.partitionOverwriteMode", "dynamic") in events_seen

    # Also verify main() does not shadow `keep_partitions` with column names `TABLES[table][1]` (would TypeError on `|=`).
    promoted_keeps = []

    class _FakeDF:
        def withColumn(self, *_a):
            return self

        def repartition(self, *_a):
            return self

        def write(self):
            return self

        def agg(self, *_a):
            return self

        def first(self):
            return type("_Sum", (), {"files": 1, "rows": 0, "missing": 0, "failed": 0})()

    class _FakeWriteDF:
        def withColumn(self, *_a):
            return self

        def repartition(self, *_a):
            return self

        @property
        def write(self):
            return self

        def mode(self, *_a):
            return self

        def partitionBy(self, *_a):
            return self

        def parquet(self, *_a):
            return None

        def agg(self, *_a):
            return _FakeDF()

    class _FakeRDD:
        def mapPartitions(self, *_a):
            return self

        def persist(self, *_a):
            return self

        def filter(self, *_a):
            return self

        def map(self, *_a):
            return []

        def unpersist(self):
            return None

    class _PassSC:
        defaultParallelism = 4

        def parallelize(self, jobs, tasks):
            return _FakeRDD()

    class _PassSpark:
        conf = _FakeConf()
        sparkContext = _PassSC()

        def createDataFrame(self, *_a, **_kw):
            return _FakeWriteDF()

        def stop(self):
            pass

    class _FakeCol:
        def __gt__(self, *_a):
            return self

        def __lt__(self, *_a):
            return self

        def cast(self, *_a):
            return self

        def alias(self, *_a):
            return self

    monkeypatch.setattr(ingest_spark, "build_session", lambda *_a: _PassSpark())
    monkeypatch.setattr(ingest_spark, "_newly_missing", lambda *_a: {("events", "stream=english/dt=2026-11-01")})
    monkeypatch.setattr(ingest_spark, "_promote_staged", lambda *_a: promoted_keeps.append(_a[-1]))
    monkeypatch.setattr(ingest_spark, "_delete_hadoop_path", lambda *_a: None)
    monkeypatch.setattr(ingest_spark, "F", type("_FakeF", (), {
        "to_timestamp": lambda *_a: _FakeCol(), "date_format": lambda *_a: _FakeCol(),
        "count": lambda *_a: _FakeCol(), "sum": lambda *_a: _FakeCol(),
        "when": lambda *_a: _FakeCol(), "col": lambda *_a: _FakeCol(),
    })())
    monkeypatch.setattr(sys, "argv", [
        "ingest_spark.py", "--start", "2026-11-01", "--end", "2026-11-01", "--out", str(tmp_path), "--tables", "events",
    ])
    ingest_spark.main()
    assert promoted_keeps == [{("events", "stream=english/dt=2026-11-01")}]

    # Legacy snapshot without `config_fingerprint` still derives fingerprint from `config_yaml`.
    fake_db.snapshot_meta.docs = [{
        "_id": "current", "sid": "old", "until": "20261130234500", "rules_version": cfg["rules"]["version"],
        "config_yaml": yaml.safe_dump(legacy_cfg),
    }]
    monkeypatch.setattr(sys, "argv", [
        "bootstrap_live.py", "--target", "snapshot", "--config", str(cfg_path),
        "--batch-out", str(tmp_path), "--mentions", str(tmp_path), "--counts", str(tmp_path),
        "--publish-since", "2026-11-15",
    ])
    with pytest.raises(SystemExit):
        bootstrap_live.main()


def test_handler_rejects_gap_before_mutating_redis():
    from stream.scorer import Handler

    def _run(out_of_order_first: bool) -> float:
        cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
        cfg["location_ids"] = ["bab_el_mandeb"]
        cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] == "bab_el_mandeb"]
        cfg["series"] = [["gazetteer", "incident"]]
        cfg["rules"] = {**cfg["rules"], "baseline_days": 1, "baseline_exclude_hours": 0,
                        "alert_z": 1.0, "sigma_floor": 0.1}

        r = _FakeRedis()
        r.set("g:bootstrap_until", "20230801234500")
        db = _FakeDB(scores=[
            {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
             "day": datetime(2023, 8, 1), "mu": 0.0, "sigma": 0.1, "S_norm": [0.0] * 96,
             "level_pct": [0.0] * 96, "n_events": [0] * 96},
        ])
        for b in range(96):
            r.hset("g:global_rolling", str(b), "10.0")

        handler = Handler.__new__(Handler)
        handler.config = cfg
        handler.state = LiveState(cfg, r, db, prefix="g:")
        handler.rules = cfg["rules"]
        handler.streams = ["english"]
        handler.scored = 0

        tied_00 = [{"event_id": 10, "location_id": "bab_el_mandeb", "loc_variant": "gazetteer",
                    "weight": 1.0, "EventRootCode": "14", "Actor1Code": "", "Actor2Code": "",
                    "SOURCEURL": "https://a.example/0", "added_epoch": 1690934400}]
        mn_00 = [(10, "https://a.example/0")]
        ev_meta_00 = {("events", "english"): ({0}, 1)}
        mn_meta_00 = {("mentions", "english"): ({0}, 1)}

        tied_15 = [{"event_id": 11, "location_id": "bab_el_mandeb", "loc_variant": "gazetteer",
                    "weight": 5.0, "EventRootCode": "14", "Actor1Code": "", "Actor2Code": "",
                    "SOURCEURL": "https://a.example/1", "added_epoch": 1690935300}]
        mn_15 = [(11, "https://a.example/1")]
        ev_meta_15 = {("events", "english"): ({0}, 1)}
        mn_meta_15 = {("mentions", "english"): ({0}, 1)}

        if out_of_order_first:
            with pytest.raises(RuntimeError, match="missing batch 20230802000000"):
                handler.apply_microbatch(
                    1,
                    {"20230802001500": tied_15},
                    {"20230802001500": mn_15},
                    {"20230802001500": 10},
                    {"20230802001500": ["events|20230802001500|english|0"]},
                    {"20230802001500": ["mentions|20230802001500|english|0"]},
                    {"20230802001500": ev_meta_15},
                    {"20230802001500": mn_meta_15},
                )
            assert not r.hgetall("g:ev:11")
            assert not r.hgetall("g:w:bab_el_mandeb|gazetteer|incident")
            assert not r.smembers("g:applied")

        handler.apply_microbatch(
            2,
            {"20230802000000": tied_00},
            {"20230802000000": mn_00},
            {"20230802000000": 10},
            {"20230802000000": ["events|20230802000000|english|0"]},
            {"20230802000000": ["mentions|20230802000000|english|0"]},
            {"20230802000000": ev_meta_00},
            {"20230802000000": mn_meta_00},
        )
        return db[score_store.COLLECTION].find_one(
            {"location_id": "bab_el_mandeb", "day": datetime(2023, 8, 2)}
        )["S_norm"][0]

    assert _run(out_of_order_first=True) == pytest.approx(_run(out_of_order_first=False), rel=0, abs=1e-12)


def test_bootstrap_live_unfinished_day_partial_since_and_publish_lock(tmp_path, monkeypatch):
    from datetime import timedelta, timezone
    import yaml
    from pymongo import MongoClient
    from batch import bootstrap_live
    from stream.snapshot import SnapshotSink

    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["location_ids"] = ["bab_el_mandeb", "suez"]
    cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] in ("bab_el_mandeb", "suez")]
    cfg["series"] = [["gazetteer", "incident"]]
    today_str = datetime.now(timezone.utc).date().isoformat()
    cfg["period"] = {"start": "2026-11-01", "end": today_str}
    cfg_path = tmp_path / "cfg_today.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg))

    fake_db = _FakeDB()

    class _FakeClient:
        def __init__(self, *_a, **_kw):
            pass

        def __getitem__(self, _name):
            return fake_db

    monkeypatch.setattr(MongoClient, "__new__", classmethod(lambda cls, *a, **kw: _FakeClient()))
    monkeypatch.setattr(sys, "argv", [
        "bootstrap_live.py", "--target", "snapshot", "--config", str(cfg_path),
        "--batch-out", str(tmp_path), "--mentions", str(tmp_path), "--counts", str(tmp_path),
    ])
    with pytest.raises(SystemExit, match="unfinished UTC day"):
        bootstrap_live.main()

    # Partial prev_day (missing 2nd location or all-None S_norm) and gap between until and since must exit cleanly.
    cfg["period"] = {"start": "2026-11-01", "end": "2026-11-30"}
    cfg_path.write_text(yaml.safe_dump(cfg))
    streams = ["english"]
    series = [("gazetteer", "incident")]
    fp = bootstrap_live.scoring_fingerprint(cfg, streams, series)
    fake_db.snapshot_meta.docs = [{
        "_id": "current", "sid": "ok1", "until": "20261110234500",
        "rules_version": cfg["rules"]["version"], "config_fingerprint": fp,
    }]
    monkeypatch.setattr(sys, "argv", [
        "bootstrap_live.py", "--target", "snapshot", "--config", str(cfg_path),
        "--batch-out", str(tmp_path), "--mentions", str(tmp_path), "--counts", str(tmp_path),
        "--publish-since", "2026-11-15",
    ])
    with pytest.raises(SystemExit, match="gap before --publish-since"):
        bootstrap_live.main()

    fake_db.snapshot_meta.docs[0]["until"] = "20261114120000"
    with pytest.raises(SystemExit, match="gap before --publish-since"):
        bootstrap_live.main()

    fake_db.snapshot_meta.docs[0]["until"] = "20261130234500"
    fake_db[score_store.COLLECTION].docs = [
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2026, 11, 1), "S_norm": [0.1] + [None] * 95},
        {"location_id": "suez", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2026, 11, 1), "S_norm": [0.1] + [None] * 95},
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2026, 11, 14), "S_norm": [0.2] + [None] * 95},
        {"location_id": "suez", "loc_variant": "gazetteer", "signal": "incident",
         "day": datetime(2026, 11, 14), "S_norm": [None] * 96},
    ]
    with pytest.raises(SystemExit, match="missing complete history on 2026-11-14"):
        bootstrap_live.main()

    # Replace-version lease lock + superseded cleanup safety.
    lock_db = _FakeDB()
    bootstrap_live.acquire_publish_lock(lock_db, "taskA", cfg["rules"]["version"], fp, "db", ttl_minutes=30)
    with pytest.raises(SystemExit, match="active publish lock"):
        bootstrap_live.acquire_publish_lock(lock_db, "taskB", cfg["rules"]["version"], fp, "db", ttl_minutes=30)

    # Simulate A's lock expiring and B taking over and finishing.
    lock_db.snapshot_meta.find_one({"_id": "publish_lock"})["expires_at"] = (
        datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=1)
    )
    bootstrap_live.acquire_publish_lock(lock_db, "taskB", cfg["rules"]["version"], fp, "db", ttl_minutes=30)
    lock_db[score_store.COLLECTION].docs = [{"_id": "b_score", "publish_id": "taskB"}]
    lock_db.alerts.docs = [{"_id": "b_alert", "publish_id": "taskB"}]
    lock_db.snapshot_meta.replace_one({"_id": "current"}, {"sid": "b", "publish_id": "taskB"}, upsert=True)
    with pytest.raises(RuntimeError, match="publish lock lost"):
        bootstrap_live.finalize_replace_cleanup(lock_db, "taskA")
    assert len(lock_db[score_store.COLLECTION].docs) == 1 and len(lock_db.alerts.docs) == 1
    bootstrap_live.finalize_replace_cleanup(lock_db, "taskB")
    assert lock_db.snapshot_meta.find_one({"_id": "publish_lock"}) is None

    # Non-replace snapshot lock renewal + release safety.
    normal_db = _FakeDB()
    bootstrap_live.acquire_publish_lock(normal_db, "pub:normal1", cfg["rules"]["version"], fp, "db", ttl_minutes=30)
    normal_db.snapshot_meta.find_one({"_id": "publish_lock"})["expires_at"] = (
        datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=1)
    )
    bootstrap_live.verify_publish_ownership(normal_db, "pub:normal1", renew_minutes=30)
    assert normal_db.snapshot_meta.find_one({"_id": "publish_lock"})["expires_at"] > (
        datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=20)
    )
    bootstrap_live.release_publish_lock(normal_db, "pub:normal1")
    assert normal_db.snapshot_meta.find_one({"_id": "publish_lock"}) is None

    # Old (>1 day) retired snapshot chunks still keep their grace_seconds window.
    chunk_db = _FakeDB()
    s1 = SnapshotSink()
    s1.add("set", "bootstrap_until", "20261101234500")
    m1 = s1.save(chunk_db, "20261101234500", "old: true\n")
    chunk_db.snapshot_chunks.docs[0]["created_at"] = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=3)
    s2 = SnapshotSink()
    s2.add("set", "bootstrap_until", "20261102234500")
    s2.save(chunk_db, "20261102234500", "new: true\n", grace_seconds=600)
    assert any(d["sid"] == m1["sid"] for d in chunk_db.snapshot_chunks.docs)
    s3 = SnapshotSink()
    s3.add("set", "bootstrap_until", "20261103234500")
    s3.save(chunk_db, "20261103234500", "newest: true\n", grace_seconds=0)
    assert not any(d["sid"] == m1["sid"] for d in chunk_db.snapshot_chunks.docs)


def test_ingest_spark_rejects_unfinished_day_and_sets_dynamic_mode(tmp_path, monkeypatch):
    from datetime import timezone
    from batch import ingest_spark

    today_str = datetime.now(timezone.utc).date().isoformat()
    monkeypatch.setattr(sys, "argv", [
        "ingest_spark.py", "--start", "2026-11-01", "--end", today_str, "--out", str(tmp_path),
    ])
    with pytest.raises(SystemExit, match="unfinished UTC date"):
        ingest_spark.main()

    events_seen = []

    class _FakeConf:
        def set(self, k, v):
            events_seen.append(("conf", k, v))

    class _FakeSC:
        defaultParallelism = 4

        def parallelize(self, jobs, tasks):
            raise RuntimeError(f"parallelized:{len(jobs)}:{tasks}")

    class _FakeSpark:
        conf = _FakeConf()
        sparkContext = _FakeSC()

    monkeypatch.setattr(ingest_spark, "build_session", lambda *_a: _FakeSpark())
    monkeypatch.setattr(sys, "argv", [
        "ingest_spark.py", "--start", "2026-11-01", "--end", "2026-11-01", "--out", str(tmp_path),
    ])
    with pytest.raises(RuntimeError, match="parallelized:"):
        ingest_spark.main()
    assert ("conf", "spark.sql.sources.partitionOverwriteMode", "dynamic") in events_seen

    # Also verify main() does not shadow `keep_partitions` with column names `TABLES[table][1]` (would TypeError on `|=`).
    promoted_keeps = []

    class _FakeDF:
        def withColumn(self, *_a):
            return self

        def repartition(self, *_a):
            return self

        def write(self):
            return self

        def agg(self, *_a):
            return self

        def first(self):
            return type("_Sum", (), {"files": 1, "rows": 0, "missing": 0, "failed": 0})()

    class _FakeWriteDF:
        def withColumn(self, *_a):
            return self

        def repartition(self, *_a):
            return self

        @property
        def write(self):
            return self

        def mode(self, *_a):
            return self

        def partitionBy(self, *_a):
            return self

        def parquet(self, *_a):
            return None

        def agg(self, *_a):
            return _FakeDF()

    class _FakeRDD:
        def mapPartitions(self, *_a):
            return self

        def persist(self, *_a):
            return self

        def filter(self, *_a):
            return self

        def map(self, *_a):
            return []

        def unpersist(self):
            return None

    class _PassSC:
        defaultParallelism = 4

        def parallelize(self, jobs, tasks):
            return _FakeRDD()

    class _PassSpark:
        conf = _FakeConf()
        sparkContext = _PassSC()

        def createDataFrame(self, *_a, **_kw):
            return _FakeWriteDF()

        def stop(self):
            pass

    class _FakeCol:
        def __gt__(self, *_a):
            return self

        def __lt__(self, *_a):
            return self

        def cast(self, *_a):
            return self

        def alias(self, *_a):
            return self

    monkeypatch.setattr(ingest_spark, "build_session", lambda *_a: _PassSpark())
    monkeypatch.setattr(ingest_spark, "_newly_missing", lambda *_a: {("events", "stream=english/dt=2026-11-01")})
    monkeypatch.setattr(ingest_spark, "_promote_staged", lambda *_a: promoted_keeps.append(_a[-1]))
    monkeypatch.setattr(ingest_spark, "_delete_hadoop_path", lambda *_a: None)
    monkeypatch.setattr(ingest_spark, "F", type("_FakeF", (), {
        "to_timestamp": lambda *_a: _FakeCol(), "date_format": lambda *_a: _FakeCol(),
        "count": lambda *_a: _FakeCol(), "sum": lambda *_a: _FakeCol(),
        "when": lambda *_a: _FakeCol(), "col": lambda *_a: _FakeCol(),
    })())
    monkeypatch.setattr(sys, "argv", [
        "ingest_spark.py", "--start", "2026-11-01", "--end", "2026-11-01", "--out", str(tmp_path), "--tables", "events",
    ])
    ingest_spark.main()
    assert promoted_keeps == [{("events", "stream=english/dt=2026-11-01")}]


def test_prune_folds_old_done_and_applied_into_done_floor():
    from stream.state import stamp_after
    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["location_ids"] = ["bab_el_mandeb"]
    cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] == "bab_el_mandeb"]
    cfg["series"] = [["gazetteer", "incident"]]
    r = _FakeRedis()
    r.set("t:bootstrap_until", "20230731234500")
    stamps = [stamp_after("20230731234500", i) for i in range(1, 96 * 5 + 1)]   # 5 days scored
    r.sadd("t:done", *stamps)
    r.sadd("t:applied", *[f"events|{s}|english|0" for s in stamps])
    state = LiveState(cfg, r, _FakeDB(), prefix="t:")
    assert state.last_contiguous == stamps[-1]
    state._prune("20230805000000")
    floor = stamp_after("20230805000000", -96 * 3)
    assert r.get("t:done_floor") == floor
    assert all(s > floor for s in r.smembers("t:done")) and floor not in r.smembers("t:done")
    assert state.applied(f"events|{stamps[0]}|english|0") and state._finished(stamps[0])
    # a restart walks on from the floor, not from bootstrap_until
    again = LiveState(cfg, r, _FakeDB(), prefix="t:")
    assert again.done_floor == floor and again.last_contiguous == stamps[-1]

    # stage_batch ignores stamps already in done_floor or done, avoiding orphan stage keys.
    state.stage_batch(stamps[0], [{"event_id": 999, "location_id": "bab_el_mandeb", "loc_variant": "gazetteer",
                                   "weight": 1.0, "EventRootCode": "14", "Actor1Code": "", "Actor2Code": "",
                                   "SOURCEURL": "https://x.test", "added_epoch": 1690934400}],
                      [(999, "https://x.test")], {("events", "english"): ({0}, 1)})
    state.stage_batch(stamps[-1], [{"event_id": 998, "location_id": "bab_el_mandeb", "loc_variant": "gazetteer",
                                    "weight": 1.0, "EventRootCode": "14", "Actor1Code": "", "Actor2Code": "",
                                    "SOURCEURL": "https://x.test", "added_epoch": 1691193600}],
                      [(998, "https://x.test")], {("events", "english"): ({0}, 1)})
    assert not r.smembers("t:staged_stamps")


def test_serving_ranking_handles_z_suffix_time(monkeypatch):
    import serving.api as api

    r = _FakeRedis()
    r.hset(f"{api.PREFIX}current:bab_el_mandeb", "time", "2026-12-01T12:00:00Z")
    r.hset(f"{api.PREFIX}current:bab_el_mandeb", "z", "3.5")
    r.hset(f"{api.PREFIX}current:bab_el_mandeb", "level_pct", "92.0")
    r.hset(f"{api.PREFIX}current:bab_el_mandeb", "n_events", "4")
    db = _FakeDB(alerts=[{
        "location_id": "bab_el_mandeb",
        "loc_variant": api.PRIMARY["loc_variant"],
        "signal": api.PRIMARY["signal"],
        "time": datetime(2026, 12, 1, 11, 0),
    }])
    monkeypatch.setattr(api, "R", r)
    monkeypatch.setattr(api, "DB", db)
    rows = api.ranking()
    bab = next(row for row in rows if row["id"] == "bab_el_mandeb")
    assert bab["alert_24h"] is True
    assert bab["z"] == 3.5


def test_historical_batch_and_live_alerts_include_news_urls(monkeypatch):
    import json as _json
    from pyspark.sql import Row
    from batch import bootstrap_live
    import serving.api as api

    # 1. Batch alerts published with evidence_map persist sample_urls and serve cleanly via /api/alerts.
    class _FakeAlertsDF:
        def __init__(self, rows):
            self._rows = rows

        def toLocalIterator(self):
            return iter(self._rows)

    db = _FakeDB()
    ep = int((datetime(2026, 11, 20, 6, 0) - datetime(1970, 1, 1)).total_seconds())
    fake_alerts = _FakeAlertsDF([Row(
        location_id="bab_el_mandeb", loc_variant="gazetteer", signal="incident",
        time_epoch=ep, z=4.2, S=1.5, n_events=3, level_pct=96.0,
    )])
    ev_map = {
        ("bab_el_mandeb", "gazetteer", "incident", ep): [{
            "unit": "bab_el_mandeb|gazetteer|19|HOU~SHIP#1",
            "contribution": 1.1,
            "new_urls_24h": 4,
            "sample_urls": ["https://news.example/red-sea-1"],
        }]
    }
    n = bootstrap_live.publish_alerts(
        fake_alerts, db, "v2", ["bab_el_mandeb"], [("gazetteer", "incident")],
        datetime(2026, 11, 1), datetime(2026, 12, 1), evidence_map=ev_map,
    )
    assert n == 1
    monkeypatch.setattr(api, "DB", db)
    res = api.alerts(location="bab_el_mandeb", variant="gazetteer", signal="incident",
                     days=0, start=None, end=None, limit=200)
    assert len(res) == 1
    assert res[0]["evidence"][0]["sample_urls"] == ["https://news.example/red-sea-1"]

    # 2. Live alerts attach sample_urls for event and count series too (not only incident).
    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["location_ids"] = ["bab_el_mandeb"]
    cfg["locations"] = [loc for loc in cfg["locations"] if loc["id"] == "bab_el_mandeb"]
    cfg["series"] = [["gazetteer", "event"], ["gazetteer", "count"]]
    cfg["rules"] = {**cfg["rules"], "baseline_days": 1, "baseline_exclude_hours": 0,
                    "alert_z": 1.0, "sigma_floor": 0.1}
    r = _FakeRedis()
    r.set("e:bootstrap_until", "20230801234500")
    scores = [
        {"location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": sig,
         "day": datetime(2023, 8, 1), "mu": 0.0, "sigma": 0.1, "S_norm": [0.0] * 96,
         "level_pct": [0.0] * 96, "n_events": [0] * 96}
        for sig in ("event", "count")
    ]
    live_db = _FakeDB(scores=scores)
    for b in range(96):
        r.hset("e:global_rolling", str(b), "10.0")
    r.set("e:ev:101", _json.dumps([{"loc": "bab_el_mandeb", "var": "gazetteer",
                                     "incident": "bab_el_mandeb|gazetteer|19|#1",
                                     "iw": 1.0, "w": 1.0, "added": 1690934400}]))
    r.rpush("e:incurl:bab_el_mandeb|gazetteer|19|#1", "https://news.example/live-event")
    r.hset("e:win:bab_el_mandeb|gazetteer|event:96", "101", "4")
    r.hset("e:w:bab_el_mandeb|gazetteer|event", "101", "1.0")
    r.hset("e:win:bab_el_mandeb|gazetteer|count:96", "_", "4")
    r.sadd("e:evbin:bab_el_mandeb|gazetteer:96", "101", "102")
    st = LiveState(cfg, r, live_db, prefix="e:")
    st.score("20230802000000", 10)
    by_sig = {a["signal"]: a for a in live_db.alerts.docs}
    assert by_sig["event"]["evidence"][0]["sample_urls"] == ["https://news.example/live-event"]
    assert by_sig["count"]["evidence"][0]["sample_urls"] == ["https://news.example/live-event"]


def test_serving_alert_news_backfills_legacy_batch_alert_and_caches(monkeypatch):
    import pandas as pd
    import serving.api as api

    alert_dt = datetime(2026, 11, 20, 6, 0)
    aid = score_store.alert_id({
        "location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident", "time": alert_dt,
    })
    db = _FakeDB(alerts=[{
        "_id": aid, "location_id": "bab_el_mandeb", "loc_variant": "gazetteer", "signal": "incident",
        "time": alert_dt, "z": 4.0, "S": 1.2, "n_events": 2, "level_pct": 95.0, "source": "batch",
    }])
    fake_raw = pd.DataFrame([{
        "GLOBALEVENTID": "777",
        "SQLDATE": "20261120",
        "DATEADDED": "20261120053000",
        "EventRootCode": "19",
        "EventCode": "190",
        "Actor1Code": "HOU",
        "Actor2Code": "SHIP",
        "ActionGeo_Type": "3",
        "ActionGeo_Lat": "12.6",
        "ActionGeo_Long": "43.35",
        "ActionGeo_CountryCode": "YM",
        "ActionGeo_FeatureID": "-2037160",
        "NumMentions": "6",
        "SOURCEURL": "https://news.example/historical-legacy",
    }])
    calls = {"n": 0}

    def _fake_load(lo, hi, streams):
        calls["n"] += 1
        return fake_raw

    monkeypatch.setattr(api, "DB", db)
    monkeypatch.setattr(api, "_load_window_events", _fake_load)
    first = api.alert_news(location="bab_el_mandeb", time="2026-11-20T06:00:00Z",
                           variant="gazetteer", signal="incident")
    assert first["cached"] is False
    assert first["evidence"][0]["sample_urls"] == ["https://news.example/historical-legacy"]
    assert calls["n"] == 1

    # Second click reads directly from MongoDB cache without re-fetching GDELT.
    second = api.alert_news(location="bab_el_mandeb", time="2026-11-20T06:00:00Z",
                            variant="gazetteer", signal="incident")
    assert second["cached"] is True
    assert second["evidence"][0]["sample_urls"] == ["https://news.example/historical-legacy"]
    assert calls["n"] == 1
