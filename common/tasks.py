"""Cluster task queue in MongoDB (Atlas): anyone on the team queues a task, the cluster runs it.

The cluster has no public address, so nothing can connect in to start a job. Instead a cron job
on the Dataproc master (dataproc/task_runner.py) connects out to Atlas every few minutes, claims
the oldest pending task and runs the matching dataproc/ script. Only the task types below exist,
and every argument is checked against a pattern before it is used, both when a task is queued
and again on the cluster (the documents in Atlas are not trusted): a task can never become an
arbitrary command.

    collection cluster_tasks, one document per task:
      _id          short random id
      type         one of TASKS
      args         {"start": "YYYY-MM-DD", "end": "YYYY-MM-DD"} where the type needs them
      env          extra environment for the script, e.g. {"SKIP_INGEST": "1"}
      note         free text from whoever queued it ("scheduled: ..." for tasks the runner queues itself)
      status       pending -> running -> succeeded | failed;  pending -> cancelled;
                   running -> cancel_requested -> failed (the runner stops the script)
      created_at, started_at, heartbeat_at, finished_at   (UTC)
      exit_code, error, log_tail, log_file
    collection cluster_runner, one document {"_id": "runner"}: last_poll, host, user, task
"""

from __future__ import annotations

import re
import uuid
from datetime import datetime, timedelta, timezone

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

TASKS_COLLECTION = "cluster_tasks"
RUNNER_COLLECTION = "cluster_runner"
STALE_MINUTES = 15          # a running task without a heartbeat for this long has lost its runner
MAX_HOURS = 12              # the five-year ingest takes about 6.5 hours
DAILY_INGEST_HOUR = 1       # UTC hour from which yesterday's GDELT is complete enough to archive
DAILY_INGEST_LOOKBACK = 7   # days each daily ingest re-checks (only missing days are downloaded)

DATE = r"\d{4}-\d{2}-\d{2}"
_SPARK_ENV = {"SPARK_EXECUTORS": r"([1-9]|1[0-6])", "SPARK_EXECUTOR_CORES": r"[1-8]"}

# type -> script, whether it takes START END, and the environment variables it may set
TASKS = {
    "check": {"script": "dataproc/check_env.sh", "dates": False, "env": {},
              "help": "what the cluster provides (dataproc/env_report.txt); a harmless first test"},
    "portwatch": {"script": "dataproc/refresh_portwatch.py", "dates": False, "env": {},
                  "help": "refresh PortWatch traffic in Atlas for the published config"},
    "ingest": {"script": "dataproc/run_ingest.sh", "dates": True, "env": _SPARK_ENV,
               "help": "download GDELT START..END into HDFS (only missing days)"},
    "publish": {"script": "dataproc/run_publish.sh", "dates": True,
                "env": {**_SPARK_ENV, "SKIP_INGEST": r"[01]", "PUBLISH_SINCE": DATE},
                "help": "score START..END and publish history, alerts, traffic and a snapshot to Atlas"},
    "backtest": {"script": "dataproc/run_backtest.sh", "dates": True, "env": _SPARK_ENV,
                 "help": "evaluate the rules on START..END against PortWatch disruptions"},
    "benchmark": {"script": "dataproc/run_benchmark.sh", "dates": False,
                  "env": {"SIZES": r"(1|10|100)( (1|10|100))*", "PHASES": r"(subtask|scoring)( (subtask|scoring))?"},
                  "help": "timing runs (dataproc/benchmark/results.csv)"},
}


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)   # pymongo returns naive UTC


def validate(task_type: str, args: dict | None, env: dict | None) -> tuple[str, dict, dict]:
    """Return (type, args, env) if the task is allowed, else raise ValueError."""
    spec = TASKS.get(task_type)
    if spec is None:
        raise ValueError(f"unknown task type {task_type!r}; one of {', '.join(TASKS)}")
    args, env = dict(args or {}), dict(env or {})
    if spec["dates"]:
        if set(args) != {"start", "end"}:
            raise ValueError(f"{task_type} needs exactly start and end, got {sorted(args)}")
        for key in ("start", "end"):
            value = args[key]
            if not isinstance(value, str) or not re.fullmatch(DATE, value):
                raise ValueError(f"{key} must be YYYY-MM-DD, got {value!r}")
            datetime.strptime(value, "%Y-%m-%d")   # raises ValueError for 2026-13-40
        if args["start"] > args["end"]:
            raise ValueError(f"start {args['start']} is after end {args['end']}")
    elif args:
        raise ValueError(f"{task_type} takes no start/end, got {sorted(args)}")
    for key, value in env.items():
        pattern = spec["env"].get(key)
        if pattern is None:
            raise ValueError(f"{task_type} does not accept {key}; allowed: {', '.join(spec['env']) or 'none'}")
        if not isinstance(value, str) or not re.fullmatch(pattern, value):
            raise ValueError(f"{key}={value!r} does not match {pattern}")
    return task_type, args, env


def command(doc: dict, python: str) -> tuple[list[str], dict]:
    """argv and extra environment for a task document, validated again (no shell is involved)."""
    task_type, args, env = validate(doc.get("type"), doc.get("args"), doc.get("env"))
    script = TASKS[task_type]["script"]
    argv = [python, script] if script.endswith(".py") else ["bash", script]
    if TASKS[task_type]["dates"]:
        argv += [args["start"], args["end"]]
    return argv, env


def submit(db, task_type: str, args: dict | None = None, env: dict | None = None, note: str = "",
           task_id: str | None = None) -> str:
    task_type, args, env = validate(task_type, args, env)
    task_id = task_id or uuid.uuid4().hex[:10]
    db[TASKS_COLLECTION].insert_one({"_id": task_id, "type": task_type, "args": args, "env": env,
                                     "note": str(note)[:200], "status": "pending", "created_at": _now()})
    db[TASKS_COLLECTION].create_index([("status", 1), ("created_at", 1)])
    return task_id


def schedule_due(db, now: datetime | None = None) -> list[str]:
    """Queue the scheduled tasks that are due; the runner calls this on every poll.

    Daily ingest: keeps the HDFS archive current, so the PC needs no copy of the raw data. From
    DAILY_INGEST_HOUR UTC (GDELT's last batch of a day is out by about 00:15) it queues
    `ingest <yesterday - DAILY_INGEST_LOOKBACK + 1> <yesterday>`; run_ingest.sh downloads only days
    missing from HDFS, so the lookback quietly fills days missed while the runner was down. The id
    is derived from the day, so it is queued once however often this runs (also if cancelled).
    """
    now = now or _now()
    yesterday = (now - timedelta(days=1 if now.hour >= DAILY_INGEST_HOUR else 2)).date()
    start = yesterday - timedelta(days=DAILY_INGEST_LOOKBACK - 1)
    task_id = f"daily-ingest-{yesterday:%Y-%m-%d}"
    try:
        submit(db, "ingest", {"start": f"{start:%Y-%m-%d}", "end": f"{yesterday:%Y-%m-%d}"},
               note="scheduled: daily ingest", task_id=task_id)
    except DuplicateKeyError:
        return []
    return [task_id]


def cancel(db, task_id: str) -> str:
    """Cancel a pending task, or ask the runner to stop a running one. Returns the new status."""
    col = db[TASKS_COLLECTION]
    if col.update_one({"_id": task_id, "status": "pending"},
                      {"$set": {"status": "cancelled", "finished_at": _now()}}).modified_count:
        return "cancelled"
    if col.update_one({"_id": task_id, "status": "running"},
                      {"$set": {"status": "cancel_requested"}}).modified_count:
        return "cancel_requested"
    doc = col.find_one({"_id": task_id}, {"status": 1})
    raise ValueError(f"task {task_id} not found" if doc is None else f"task {task_id} is already {doc['status']}")


def claim_next(db, runner: str) -> dict | None:
    """Atomically move the oldest pending task to running (only one runner can win it)."""
    now = _now()
    return db[TASKS_COLLECTION].find_one_and_update(
        {"status": "pending"},
        {"$set": {"status": "running", "runner": runner, "started_at": now, "heartbeat_at": now}},
        sort=[("created_at", 1)], return_document=ReturnDocument.AFTER)


def heartbeat(db, task_id: str) -> str | None:
    """Mark the task alive; returns its status (cancel_requested tells the runner to stop)."""
    doc = db[TASKS_COLLECTION].find_one_and_update(
        {"_id": task_id, "status": {"$in": ["running", "cancel_requested"]}},
        {"$set": {"heartbeat_at": _now()}}, projection={"status": 1}, return_document=ReturnDocument.AFTER)
    return doc["status"] if doc else None


def finish(db, task_id: str, ok: bool, exit_code: int | None, log_tail: str, error: str = "",
           log_file: str = "") -> None:
    db[TASKS_COLLECTION].update_one(
        {"_id": task_id},
        {"$set": {"status": "succeeded" if ok else "failed", "exit_code": exit_code, "error": error[:500],
                  "log_tail": log_tail[-4000:], "log_file": log_file, "finished_at": _now()}})


def fail_stale(db, minutes: int = STALE_MINUTES) -> int:
    """Tasks still marked running whose runner stopped sending heartbeats (e.g. the master rebooted)."""
    return db[TASKS_COLLECTION].update_many(
        {"status": {"$in": ["running", "cancel_requested"]}, "heartbeat_at": {"$lt": _now() - timedelta(minutes=minutes)}},
        {"$set": {"status": "failed", "error": f"no heartbeat for {minutes} minutes (runner lost)",
                  "finished_at": _now()}}).modified_count


def record_poll(db, host: str, user: str, task_id: str | None) -> None:
    db[RUNNER_COLLECTION].update_one({"_id": "runner"},
                                     {"$set": {"last_poll": _now(), "host": host, "user": user, "task": task_id}},
                                     upsert=True)


def recent(db, limit: int = 20) -> list[dict]:
    return list(db[TASKS_COLLECTION].find({}, {"log_tail": 0}).sort("created_at", -1).limit(limit))


def runner_status(db) -> dict | None:
    return db[RUNNER_COLLECTION].find_one({"_id": "runner"})
