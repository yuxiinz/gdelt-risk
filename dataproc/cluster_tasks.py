"""Queue cluster tasks from any machine with access to Atlas, and follow them (common/tasks.py).

The cron runner on the Dataproc master picks a task up within about 5 minutes
(dataproc/install_task_runner.sh). Task types and the settings each accepts:

    check       what the cluster provides; a harmless first test
    portwatch   refresh PortWatch traffic in Atlas for the published config
    ingest      START END   download GDELT into HDFS (SPARK_EXECUTORS, SPARK_EXECUTOR_CORES)
    publish     START END   score and publish to Atlas (also SKIP_INGEST=1, PUBLISH_SINCE=YYYY-MM-DD)
    backtest    START END   evaluate against PortWatch disruptions (SPARK_EXECUTORS, SPARK_EXECUTOR_CORES)
    benchmark               timing runs (SIZES="1 10", PHASES="subtask scoring")

    source .env
    .venv/bin/python dataproc/cluster_tasks.py submit check
    .venv/bin/python dataproc/cluster_tasks.py submit publish 2022-01-01 2026-12-06 --set SKIP_INGEST=1 --note "weekly"
    .venv/bin/python dataproc/cluster_tasks.py list
    .venv/bin/python dataproc/cluster_tasks.py show <id>        # status and the end of the log
    .venv/bin/python dataproc/cluster_tasks.py cancel <id>
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common import tasks  # noqa: E402
from common.score_store import DEFAULT_MONGO_DB  # noqa: E402


def _fmt(t) -> str:
    return f"{t:%m-%d %H:%M}" if t else "-"


def _runner_line(db) -> str:
    runner = tasks.runner_status(db)
    if runner is None:
        return "runner: never polled (install it on the cluster: dataproc/install_task_runner.sh)"
    age = datetime.now(timezone.utc).replace(tzinfo=None) - runner["last_poll"]
    busy = f", running {runner['task']}" if runner.get("task") else ""
    warn = ("  <- no poll for over 15 minutes: check cron and Atlas Network Access on the cluster"
            if age > timedelta(minutes=tasks.STALE_MINUTES) else "")
    return f"runner: last poll {_fmt(runner['last_poll'])} UTC on {runner.get('host')}{busy}{warn}"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mongo", default=os.environ.get("RISK_MONGO"), help="default: $RISK_MONGO")
    parser.add_argument("--mongo-db", default=os.environ.get("RISK_MONGO_DB", DEFAULT_MONGO_DB))
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("submit", help="queue a task")
    p.add_argument("type", choices=list(tasks.TASKS))
    p.add_argument("dates", nargs="*", metavar="START END")
    p.add_argument("--set", action="append", default=[], metavar="KEY=VALUE", help="environment for the script")
    p.add_argument("--note", default="")
    p = sub.add_parser("list", help="recent tasks and the runner's last poll")
    p.add_argument("--limit", type=int, default=15)
    sub.add_parser("show", help="one task with the end of its log").add_argument("id")
    sub.add_parser("cancel", help="cancel a pending task or stop a running one").add_argument("id")
    args = parser.parse_args()
    if not args.mongo:
        sys.exit("RISK_MONGO is not set (source .env)")

    from pymongo import MongoClient
    client = MongoClient(args.mongo, serverSelectionTimeoutMS=20000)
    db = client[args.mongo_db]
    try:
        if args.cmd == "submit":
            if len(args.dates) not in (0, 2):
                sys.exit("give START and END, or no dates")
            dates = dict(zip(("start", "end"), args.dates))
            env = dict(kv.split("=", 1) for kv in args.set if "=" in kv)
            if len(env) != len(args.set):
                sys.exit("--set takes KEY=VALUE")
            try:
                task_id = tasks.submit(db, args.type, dates, env, args.note)
            except ValueError as err:
                sys.exit(str(err))
            print(f"queued {args.type} as {task_id}; the cluster picks it up within about 5 minutes")
            print(_runner_line(db))
        elif args.cmd == "list":
            print(_runner_line(db))
            for t in tasks.recent(db, args.limit):
                what = " ".join(filter(None, [t["type"], *t.get("args", {}).values(),
                                              *(f"{k}={v}" for k, v in t.get("env", {}).items())]))
                print(f"{t['_id']}  {t['status']:<16} {_fmt(t.get('created_at'))} -> {_fmt(t.get('finished_at'))}  "
                      f"{what}{'  # ' + t['note'] if t.get('note') else ''}")
        elif args.cmd == "show":
            t = db[tasks.TASKS_COLLECTION].find_one({"_id": args.id})
            if t is None:
                sys.exit(f"task {args.id} not found")
            for key in ("type", "args", "env", "note", "status", "created_at", "started_at", "heartbeat_at",
                        "finished_at", "exit_code", "error", "log_file"):
                if t.get(key) not in (None, "", {}):
                    print(f"{key:>12}: {t[key]}")
            if t.get("log_tail"):
                print("--- end of log ---\n" + t["log_tail"])
        elif args.cmd == "cancel":
            try:
                print(f"{args.id}: {tasks.cancel(db, args.id)}")
            except ValueError as err:
                sys.exit(str(err))
    finally:
        client.close()


if __name__ == "__main__":
    main()
