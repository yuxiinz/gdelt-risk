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

    def replace_one(self, filt, doc, upsert=False):
        if self.fail_write:
            raise RuntimeError("transient Atlas error")
        self.docs = [d for d in self.docs if d.get("_id") != filt.get("_id")]
        self.docs.append({"_id": filt.get("_id"), **doc})

    def update_one(self, *args, **kwargs):
        if self.fail_write:
            raise RuntimeError("transient Atlas error")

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
