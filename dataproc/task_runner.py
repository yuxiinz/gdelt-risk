"""Cluster side of the task queue (common/tasks.py). cron runs it on the Dataproc master every few
minutes (dataproc/install_task_runner.sh sets that up):

  1. connect out to MongoDB Atlas and record the poll (the queue shows when the runner was last alive);
  2. mark tasks whose runner disappeared (no heartbeat) as failed;
  2b. queue scheduled tasks that are due: once a day, an ingest of the last 7 days (only days
     missing from HDFS are downloaded), so HDFS keeps the full raw archive (--no-schedule: off);
  3. claim the oldest pending task, run its dataproc/ script with a log in --log-dir, send a
     heartbeat every minute (and stop the script if someone cancelled it), store the exit code
     and the end of the log; repeat until the queue is empty, then exit.

cron starts it under `flock -n`, so while a long task runs the next polls simply skip.
Writes to Atlas come from this master node, so its address must stay in Atlas' Network Access list.

    set -a; . ~/.gdelt-risk.env; set +a; dataproc/venv/bin/python dataproc/task_runner.py
"""

from __future__ import annotations

import argparse
import getpass
import os
import signal
import socket
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pymongo import MongoClient
from pymongo.errors import PyMongoError

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common import tasks  # noqa: E402
from common.score_store import DEFAULT_MONGO_DB  # noqa: E402

HOST, USER = socket.gethostname(), getpass.getuser()


def log(message: str) -> None:
    print(f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} {message}", flush=True)


def tail(path: Path, lines: int = 60) -> str:
    try:
        with open(path, "rb") as f:
            f.seek(max(0, f.seek(0, os.SEEK_END) - 16384))
            return "\n".join(f.read().decode("utf-8", "replace").splitlines()[-lines:])
    except OSError:
        return ""


def _retry(action, attempts: int = 5, wait: float = 30):
    """Atlas writes that must not be lost (the final status): retry over short outages."""
    for i in range(attempts):
        try:
            return action()
        except PyMongoError as err:
            log(f"MongoDB write failed ({err}); retry {i + 1}/{attempts}")
            if i + 1 == attempts:
                raise
            time.sleep(wait)


def _stop(proc: subprocess.Popen, grace: float = 60) -> None:
    """Stop the script and everything it started (Spark drivers run in its process group)."""
    for sig, wait in ((signal.SIGTERM, grace), (signal.SIGKILL, 10)):
        try:
            os.killpg(proc.pid, sig)
        except ProcessLookupError:
            return
        try:
            proc.wait(timeout=wait)
            return
        except subprocess.TimeoutExpired:
            continue


def run_task(db, doc: dict, python: str, log_dir: Path, beat_seconds: float = 60,
             max_hours: float = tasks.MAX_HOURS) -> bool:
    task_id = doc["_id"]
    try:
        argv, extra_env = tasks.command(doc, python)
    except ValueError as err:   # the document in Atlas is not trusted
        log(f"task {task_id} rejected: {err}")
        _retry(lambda: tasks.finish(db, task_id, False, None, "", f"rejected: {err}"))
        return False
    log_file = log_dir / f"{task_id}_{doc['type']}.log"
    env = {**os.environ, **extra_env, "USER": USER, "PYTHONUNBUFFERED": "1"}
    log(f"task {task_id} start: {' '.join(argv)} {extra_env or ''} -> {log_file}")
    error, deadline = "", time.monotonic() + max_hours * 3600
    with open(log_file, "w") as out:
        proc = subprocess.Popen(argv, cwd=ROOT, env=env, stdout=out, stderr=subprocess.STDOUT,
                                start_new_session=True)
        while True:
            try:
                code = proc.wait(timeout=beat_seconds)
                break
            except subprocess.TimeoutExpired:
                pass
            try:
                status = tasks.heartbeat(db, task_id)
                tasks.record_poll(db, HOST, USER, task_id)
            except PyMongoError as err:
                log(f"heartbeat failed ({err}); the task keeps running")
                status = "running"
            if status != "running":
                error = "cancelled" if status == "cancel_requested" else f"task is {status} in MongoDB; stopped"
            elif time.monotonic() > deadline:
                error = f"stopped after {max_hours} hours"
            if error:
                _stop(proc)
                code = proc.wait()
                break
    ok = code == 0 and not error
    log(f"task {task_id} {'succeeded' if ok else 'failed'} (exit {code}{', ' + error if error else ''})")
    _retry(lambda: tasks.finish(db, task_id, ok, code, tail(log_file), error, str(log_file)))
    return ok


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mongo", default=os.environ.get("RISK_MONGO"), help="default: $RISK_MONGO")
    parser.add_argument("--mongo-db", default=os.environ.get("RISK_MONGO_DB", DEFAULT_MONGO_DB))
    parser.add_argument("--log-dir", type=Path, default=Path.home() / "gdelt-risk-tasks")
    parser.add_argument("--python", default=sys.executable, help="interpreter for .py task scripts")
    parser.add_argument("--no-schedule", action="store_true", help="do not queue the daily ingest")
    args = parser.parse_args()
    if not args.mongo:
        sys.exit("RISK_MONGO is not set (put it in ~/.gdelt-risk.env)")
    args.log_dir.mkdir(parents=True, exist_ok=True)
    client = MongoClient(args.mongo, serverSelectionTimeoutMS=20000)
    db = client[args.mongo_db]
    try:
        tasks.record_poll(db, HOST, USER, None)
        stale = tasks.fail_stale(db)
        if stale:
            log(f"marked {stale} task(s) without heartbeat as failed")
        if not args.no_schedule:
            for task_id in tasks.schedule_due(db):
                log(f"queued scheduled task {task_id}")
        while (doc := tasks.claim_next(db, f"{USER}@{HOST}")) is not None:
            run_task(db, doc, args.python, args.log_dir)
            tasks.record_poll(db, HOST, USER, None)
    except PyMongoError as err:
        log(f"cannot use MongoDB: {err}. If this node's address changed, add it to Atlas Network Access "
            f"(curl -s https://api.ipify.org prints it).")
        sys.exit(1)
    finally:
        client.close()


if __name__ == "__main__":
    main()
