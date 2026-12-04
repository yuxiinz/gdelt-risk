"""Load the latest live-state snapshot from MongoDB (Atlas) into this machine's Redis.

The cluster runs `batch/bootstrap_live.py --target snapshot`, which stores the live scorer's
state as of T (plus the config it used) in MongoDB. This script, run on the live machine:

  1. reads the snapshot pointer and refuses an incomplete snapshot;
  2. deletes every Redis key under --redis-prefix (a snapshot replaces the live state);
  3. replays the snapshot's operations into Redis;
  4. writes the snapshot's config to --config-out, so the scorer and producer use exactly the
     config the cluster used (period start fixes the bin numbers; rules, streams, series);
  5. prints the last covered batch stamp T; the producer resumes right after it and catches up
     from the GDELT archive.

    RISK_MONGO='mongodb+srv://...' .venv/bin/python live/load_snapshot.py --config-out live/run/config.yaml
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common.score_store import DEFAULT_MONGO_DB, DEFAULT_REDIS_PREFIX  # noqa: E402
from stream import snapshot  # noqa: E402


def load_snapshot(db, r, prefix: str, config_out: Path) -> dict:
    """Download, verify, and atomically swap a snapshot from MongoDB into Redis, then write config."""
    meta = snapshot.load_meta(db)
    if meta is None:
        raise RuntimeError("no snapshot in MongoDB; run batch/bootstrap_live.py --target snapshot first")
    began = time.time()
    # Download & verify every chunk before modifying live Redis keys.
    ops = list(snapshot.iter_ops(db, meta))
    if len(ops) != meta["ops"]:
        raise RuntimeError(f"snapshot {meta['sid']} has {meta['ops']} operations but {len(ops)} were read")

    stage_prefix = f"__stage:{meta['sid']}:{prefix}"
    for key in r.scan_iter(f"{stage_prefix}*", count=10000):
        r.delete(key)
    try:
        snapshot.apply(r, stage_prefix, ops)
        removed = 0
        for key in r.scan_iter(f"{prefix}*", count=10000):
            r.delete(key)
            removed += 1
        for key in r.scan_iter(f"{stage_prefix}*", count=10000):
            key_str = key.decode() if isinstance(key, bytes) else str(key)
            suffix = key_str[len(stage_prefix):]
            r.rename(key, f"{prefix}{suffix}")
    except Exception:
        for key in r.scan_iter(f"{stage_prefix}*", count=10000):
            r.delete(key)
        raise

    config_out.parent.mkdir(parents=True, exist_ok=True)
    tmp_cfg = config_out.with_name(config_out.name + ".tmp")
    tmp_cfg.write_text(meta["config_yaml"], encoding="utf-8")
    tmp_cfg.replace(config_out)
    print(f"loaded snapshot {meta['sid']} (created {meta['created_at']:%Y-%m-%d %H:%M} UTC, "
          f"{meta['bytes'] / 1e6:.1f} MB): {len(ops)} operations into {prefix}* "
          f"(removed {removed} old keys) in {time.time() - began:.0f}s; config -> {config_out}", file=sys.stderr)
    return meta


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mongo", default=os.environ.get("RISK_MONGO", "mongodb://localhost:27017"),
                        help="default: $RISK_MONGO, else local MongoDB")
    parser.add_argument("--mongo-db", default=os.environ.get("RISK_MONGO_DB", DEFAULT_MONGO_DB))
    parser.add_argument("--redis", default=os.environ.get("RISK_REDIS", "redis://localhost:6379/0"))
    parser.add_argument("--redis-prefix", default=os.environ.get("RISK_REDIS_PREFIX", DEFAULT_REDIS_PREFIX))
    parser.add_argument("--config-out", required=True, help="where to write the snapshot's config")
    args = parser.parse_args()

    import redis
    from pymongo import MongoClient
    db = MongoClient(args.mongo)[args.mongo_db]
    r = redis.Redis.from_url(args.redis)
    try:
        meta = load_snapshot(db, r, args.redis_prefix, Path(args.config_out))
    except RuntimeError as err:
        sys.exit(str(err))
    print(meta["until"])


if __name__ == "__main__":
    main()
