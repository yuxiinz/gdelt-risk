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
    """Download, verify, and rollback-safely swap a snapshot from MongoDB into Redis, then write config."""
    meta = snapshot.load_meta(db)
    if meta is None:
        raise RuntimeError("no snapshot in MongoDB; run batch/bootstrap_live.py --target snapshot first")
    began = time.time()
    # Download & verify every chunk before modifying live Redis keys.
    ops = list(snapshot.iter_ops(db, meta))
    if len(ops) != meta["ops"]:
        raise RuntimeError(f"snapshot {meta['sid']} has {meta['ops']} operations but {len(ops)} were read")

    stage_prefix = f"__stage:{meta['sid']}:{prefix}"
    backup_prefix = f"__backup:{meta['sid']}:{prefix}"
    for key in list(r.scan_iter(f"{stage_prefix}*", count=10000)) + list(r.scan_iter(f"{backup_prefix}*", count=10000)):
        r.delete(key)

    def _key_str(k) -> str:
        return k.decode() if isinstance(k, bytes) else str(k)

    try:
        snapshot.apply(r, stage_prefix, ops)
        backed_up: list[tuple[str, str]] = []
        swapped: list[str] = []
        old_keys = [_key_str(k) for k in r.scan_iter(f"{prefix}*", count=10000)]
        try:
            for old_key in old_keys:
                bak_key = f"{backup_prefix}{old_key[len(prefix):]}"
                r.rename(old_key, bak_key)
                backed_up.append((bak_key, old_key))
            stage_keys = [_key_str(k) for k in r.scan_iter(f"{stage_prefix}*", count=10000)]
            for stage_key in stage_keys:
                dst_key = f"{prefix}{stage_key[len(stage_prefix):]}"
                r.rename(stage_key, dst_key)
                swapped.append(dst_key)
            config_out.parent.mkdir(parents=True, exist_ok=True)
            tmp_cfg = config_out.with_name(config_out.name + ".tmp")
            tmp_cfg.write_text(meta["config_yaml"], encoding="utf-8")
            tmp_cfg.replace(config_out)
        except Exception:
            for dst_key in swapped:
                r.delete(dst_key)
            for bak_key, old_key in backed_up:
                r.rename(bak_key, old_key)
            raise
        for bak_key, _ in backed_up:
            r.delete(bak_key)
    except Exception:
        for key in r.scan_iter(f"{stage_prefix}*", count=10000):
            r.delete(key)
        raise
    print(f"loaded snapshot {meta['sid']} (created {meta['created_at']:%Y-%m-%d %H:%M} UTC, "
          f"{meta['bytes'] / 1e6:.1f} MB): {len(ops)} operations into {prefix}* "
          f"(replaced {len(old_keys)} old keys) in {time.time() - began:.0f}s; config -> {config_out}", file=sys.stderr)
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
