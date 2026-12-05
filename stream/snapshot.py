"""Live-state snapshots: the Redis writes of batch/bootstrap_live.py as a portable list of operations.

The cluster cannot reach the PC's Redis, so bootstrap_live.py records its writes as operations,
stores them compressed in MongoDB (Atlas), and live/load_snapshot.py replays them into Redis on
the PC. Writing straight to a reachable Redis uses the same operations, so both paths give the
same Redis contents (tests/test_warm_start.py compares them key by key).

Operation: [op, key, payload, ttl]
    set     payload = value
    hset    payload = {field: value}
    sadd    payload = [members]
    rpush   payload = [members]   (replaces the list)
    zadd    payload = {member: score}
ttl is seconds (garbage collection only; all logic uses bin numbers) or null.

MongoDB layout (all in the score database):
    snapshot_chunks  {_id: "<sid>:<i>", sid, i, data: zlib(JSON lines)}, at most CHUNK bytes each
    snapshot_meta    {_id: "current", sid, until, created_at, ops, bytes, config_yaml}
Only the latest snapshot is kept: chunks are written under a new sid, then the pointer is
switched, then older chunks are deleted, so a reader never sees a half-written snapshot.
"""

from __future__ import annotations

import json
import uuid
import zlib
from datetime import datetime, timedelta, timezone

CHUNK = 4 * 1024 * 1024
OPS = ("set", "hset", "sadd", "rpush", "zadd")


def _plain(value):
    """Redis accepts str / int / float; NaN stays a float (stored as "nan", read back as null)."""
    return value if isinstance(value, (str, int, float)) else str(value)


def apply(redis_client, prefix: str, ops, batch: int = 5000) -> int:
    """Apply operations to Redis with pipelines. Returns the number applied."""
    pipe = redis_client.pipeline(transaction=False)
    n = 0
    for op, key, payload, ttl in ops:
        k = prefix + key
        if op == "set":
            pipe.set(k, _plain(payload))
        elif op == "hset":
            pipe.hset(k, mapping={f: _plain(v) for f, v in payload.items()})
        elif op == "sadd":
            pipe.sadd(k, *payload)
        elif op == "rpush":
            pipe.delete(k)
            pipe.rpush(k, *payload)
        elif op == "zadd":
            pipe.zadd(k, payload)
        else:
            raise ValueError(f"unknown snapshot operation {op!r}")
        if ttl:
            pipe.expire(k, int(ttl))
        n += 1
        if n % batch == 0:
            pipe.execute()
    pipe.execute()
    return n


class RedisSink:
    """Write operations to a reachable Redis as they come."""

    def __init__(self, redis_client, prefix: str) -> None:
        self.r, self.prefix, self.buffer, self.count = redis_client, prefix, [], 0

    def add(self, op: str, key: str, payload, ttl: int | None = None) -> None:
        self.buffer.append((op, key, payload, ttl))
        if len(self.buffer) >= 5000:
            self.flush()

    def flush(self) -> None:
        self.count += apply(self.r, self.prefix, self.buffer)
        self.buffer = []


class SnapshotSink:
    """Collect operations as compressed JSON-lines chunks, then save them to MongoDB."""

    def __init__(self) -> None:
        self.chunks: list[bytes] = []
        self._lines: list[str] = []
        self._size = 0
        self.count = 0
        self.raw_bytes = 0

    def add(self, op: str, key: str, payload, ttl: int | None = None) -> None:
        line = json.dumps([op, key, payload, ttl], separators=(",", ":"))
        self._lines.append(line)
        self._size += len(line) + 1
        self.count += 1
        if self._size >= 4 * CHUNK:      # JSON compresses about 4-8x; keep chunks well under 16 MB
            self._seal()

    def _seal(self) -> None:
        if self._lines:
            raw = ("\n".join(self._lines) + "\n").encode()
            self.raw_bytes += len(raw)
            self.chunks.append(zlib.compress(raw, 6))
            self._lines, self._size = [], 0

    def flush(self) -> None:
        pass

    def save(self, db, until: str, config_yaml: str, rules_version: str | None = None,
             config_fingerprint: str | None = None, grace_seconds: int = 600,
             publish_id: str | None = None) -> dict:
        self._seal()
        sid = uuid.uuid4().hex[:12]
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        prev = load_meta(db)
        for i, data in enumerate(self.chunks):
            db.snapshot_chunks.replace_one({"_id": f"{sid}:{i:05d}"},
                                           {"sid": sid, "i": i, "data": data, "created_at": now}, upsert=True)
        meta = {"sid": sid, "until": until, "created_at": now,
                "ops": self.count, "chunks": len(self.chunks), "bytes": sum(map(len, self.chunks)),
                "raw_bytes": self.raw_bytes, "config_yaml": config_yaml}
        if rules_version is not None:
            meta["rules_version"] = rules_version
        if config_fingerprint is not None:
            meta["config_fingerprint"] = config_fingerprint
        if publish_id is not None:
            meta["publish_id"] = publish_id
        db.snapshot_meta.replace_one({"_id": "current"}, meta, upsert=True)
        if prev and prev.get("sid") and prev["sid"] != sid:
            db.snapshot_chunks.update_many(
                {"sid": prev["sid"], "retired_at": {"$exists": False}},
                {"$set": {"retired_at": now}},
            )
        if grace_seconds <= 0:
            db.snapshot_chunks.delete_many({"sid": {"$ne": sid}, "retired_at": {"$exists": True}})
        else:
            cutoff = now - timedelta(seconds=grace_seconds)
            db.snapshot_chunks.delete_many({"sid": {"$ne": sid}, "retired_at": {"$lt": cutoff}})
        db.snapshot_chunks.delete_many(
            {"sid": {"$ne": sid}, "retired_at": {"$exists": False}, "created_at": {"$lt": now - timedelta(days=1)}}
        )
        return meta


def load_meta(db) -> dict | None:
    return db.snapshot_meta.find_one({"_id": "current"})


def iter_ops(db, meta: dict):
    """Operations of a saved snapshot, in order."""
    for i in range(meta["chunks"]):
        chunk = db.snapshot_chunks.find_one({"_id": f"{meta['sid']}:{i:05d}"})
        if chunk is None:
            raise RuntimeError(f"snapshot {meta['sid']} is missing chunk {i}; it was replaced while loading")
        for line in zlib.decompress(chunk["data"]).decode().splitlines():
            op, key, payload, ttl = json.loads(line)
            yield op, key, payload, ttl
