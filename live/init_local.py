"""Prepare batch history and the cursor for one Compose pipeline."""

from __future__ import annotations

import argparse
from datetime import date, datetime
import fcntl
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

import redis
from pymongo import MongoClient

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from batch.bootstrap_live import validate_publish_period  # noqa: E402
from common.config import dump_config, load_config  # noqa: E402
from common.portwatch import run as fetch_portwatch  # noqa: E402
from common.score_store import COLLECTION  # noqa: E402
from live.load_snapshot import load_snapshot  # noqa: E402
from live.producer import stamp_time, write_cursor  # noqa: E402


def initialize_local(config_path: Path, data: Path, run: Path, history_end: str | None,
                     replay_end: str | None = None) -> None:
    config = load_config(config_path)
    period = config["period"]
    if history_end:
        period["end"] = history_end
    validate_publish_period(period)
    end = date.fromisoformat(period["end"])
    if date.fromisoformat(period["start"]) > end:
        sys.exit("History start must be on or before the history end.")
    expected = end.strftime("%Y%m%d234500")
    data_end = max(end, date.fromisoformat(replay_end)) if replay_end else end
    download_inputs = os.environ.get("RISK_PREPARE_DATA") == "1"
    if download_inputs:
        validate_publish_period({"end": data_end.isoformat()})

    history = run / "init-history.yaml"
    cursor = run / "last_stamp.txt"
    if history.exists() and load_config(history) != config:
        sys.exit("History configuration changed. Use a separate run directory and data namespace.")

    redis_url = os.environ["RISK_REDIS"]
    prefix = os.environ["RISK_REDIS_PREFIX"]
    mongo_uri = os.environ["RISK_MONGO"]
    with redis.Redis.from_url(redis_url, decode_responses=True) as state, MongoClient(mongo_uri) as mongo:
        scores = mongo[os.environ["RISK_MONGO_DB"]][COLLECTION]
        until = state.get(prefix + "bootstrap_until")
        has_history = scores.find_one({"day": datetime.fromisoformat(end.isoformat())}, {"_id": 1}) is not None
        ready = until == expected and has_history
        if cursor.exists():
            verify_cursor(cursor, ready, expected)
            if download_inputs and replay_end and cursor.read_text().strip() < data_end.strftime("%Y%m%d234500"):
                prepare_inputs(config_path, data, data_end)
            return

        if (run / "checkpoint").exists() or (until and until != expected):
            sys.exit("A checkpoint or a different history already exists. Restore the matching state.")
        if urlsplit(mongo_uri).hostname != "mongo":
            sys.exit("Initialize the external MongoDB run and its cursor before starting Compose.")
        if not history.exists() and (next(state.scan_iter(prefix + "*"), None) or scores.find_one({}, {"_id": 1})):
            sys.exit("Existing pipeline data has no cursor. Restore the state or use a separate namespace.")
        if download_inputs and (not ready or replay_end):
            prepare_inputs(config_path, data, data_end)
        if not ready:
            prepare_history(data, run, history, config)
            if state.get(prefix + "bootstrap_until") != expected or not scores.find_one(
                {"day": datetime.fromisoformat(end.isoformat())}, {"_id": 1}
            ):
                sys.exit("Batch initialization did not publish both Redis and MongoDB history.")
        write_cursor(cursor, expected)
        print(f"Local history initialized through {expected}.")


def verify_cursor(cursor: Path, ready: bool, expected: str) -> None:
    if not ready or stamp_time(cursor.read_text(encoding="utf-8").strip()) < stamp_time(expected):
        sys.exit("Saved cursor, Redis state, and MongoDB history disagree. Restore the matching state.")
    print(f"History already initialized through {expected}. Keeping the current cursor.")


def initialize_atlas(run: Path) -> None:
    mongo_uri = os.environ["RISK_MONGO"]
    if not mongo_uri or urlsplit(mongo_uri).hostname == "mongo":
        sys.exit("Atlas mode requires an Atlas URI. Set RISK_MONGO in .env before loading compose/atlas.env.")

    config_path = run / "config.yaml"
    cursor = run / "last_stamp.txt"
    prefix = os.environ["RISK_REDIS_PREFIX"]
    with redis.Redis.from_url(os.environ["RISK_REDIS"], decode_responses=True) as state, MongoClient(mongo_uri) as mongo:
        db = mongo[os.environ["RISK_MONGO_DB"]]
        until = state.get(prefix + "bootstrap_until")
        if not cursor.exists():
            if (run / "checkpoint").exists():
                sys.exit("A checkpoint exists without a cursor. Restore the matching state.")
            if not until:
                if next(state.scan_iter(prefix + "*"), None):
                    sys.exit("Redis contains state without a snapshot. Restore it or use a separate namespace.")
                try:
                    load_snapshot(db, state, prefix, config_path)
                except RuntimeError as error:
                    sys.exit(str(error))
                until = state.get(prefix + "bootstrap_until")

        if not config_path.is_file():
            sys.exit("The saved Atlas configuration is missing. Restore it or use a separate namespace.")
        config = load_config(config_path)
        end = datetime.fromisoformat(config["period"]["end"])
        expected = end.strftime("%Y%m%d234500")
        ready = until == expected and db[COLLECTION].find_one({"day": end}, {"_id": 1}) is not None
        if cursor.exists():
            verify_cursor(cursor, ready, expected)
        elif ready:
            write_cursor(cursor, expected)
            print(f"Atlas history initialized through {expected}.")
        else:
            sys.exit("Atlas snapshot, Redis state, and MongoDB history disagree. Check the Dataproc publish.")


def prepare_inputs(config_path: Path, data: Path, end: date) -> None:
    print(f"Preparing GDELT input through {end.isoformat()} in {data}.")
    env = {**os.environ, "RISK_CONFIG": str(config_path), "RISK_DATA": str(data)}
    fetcher = ROOT / "slice_red_sea" / "fetch_filter.py"
    for kind in ("events", "mentions"):
        subprocess.run([sys.executable, str(fetcher), kind, "--end", end.isoformat()], env=env, check=True)

    names = ("portwatch_daily.parquet", "disruptions.csv")
    if all((data / name).is_file() for name in names):
        return
    with TemporaryDirectory(dir=data) as directory:
        staging = Path(directory)
        fetch_portwatch(config_path, staging)
        for name in names:
            (staging / name).replace(data / name)


def prepare_history(data: Path, run: Path, history: Path, config: dict) -> None:
    events = data / "candidates" / "events"
    mentions = data / "candidates" / "mentions"
    counts = data / "counts" / "events"
    for path in (events, mentions, counts):
        if not any(path.rglob("*.parquet")):
            sys.exit(f"No Parquet files found in {path}. Prepare history before starting Compose.")
    pending = history.with_suffix(".tmp")
    dump_config(config, pending)
    pending.replace(history)
    labels = data / "disruptions.csv"
    traffic = data / "portwatch_daily.parquet"
    batch_out = run / "batch"
    subprocess.run(
        [sys.executable, str(ROOT / "batch/score_spark.py"), "--config", str(history),
         "--events", str(events), "--mentions", str(mentions), "--counts", str(counts),
         "--out", str(batch_out), "--shuffle-partitions", "16"]
        + (["--disruptions", str(labels)] if labels.is_file() else []),
        check=True,
    )
    subprocess.run(
        [sys.executable, str(ROOT / "batch/bootstrap_live.py"), "--config", str(history),
         "--batch-out", str(batch_out), "--mentions", str(mentions), "--counts", str(counts)]
        + (["--traffic", str(traffic)] if traffic.is_file() else []),
        check=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["live", "red-sea", "atlas"], default="live")
    parser.add_argument("--config", type=Path, default=Path("live/config_live.yaml"))
    parser.add_argument("--data", type=Path, default=Path("live/data"))
    parser.add_argument("--run", type=Path, default=Path("live/run"))
    parser.add_argument("--history-end", default=os.environ.get("RISK_HISTORY_END"))
    parser.add_argument("--replay-end", default=os.environ.get("RISK_REPLAY_END"))
    args = parser.parse_args()
    args.run.mkdir(parents=True, exist_ok=True)
    with (args.run / ".init.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if args.mode == "atlas":
            initialize_atlas(args.run)
        else:
            replay_end = args.replay_end if args.mode == "red-sea" else None
            initialize_local(args.config, args.data, args.run, args.history_end, replay_end)


if __name__ == "__main__":
    main()
