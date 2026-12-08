"""Cluster task queue (common/tasks.py, dataproc/task_runner.py, dataproc/refresh_portwatch.py).

  * only known task types with arguments matching their patterns can be queued or run;
  * a pending task is claimed by exactly one runner; cancel / stale-heartbeat transitions;
  * the runner records success, failure, cancellation and rejected documents;
  * the PortWatch refresh uses the published snapshot's config up to today and fills `traffic`.

The validation tests need nothing; the rest need a local MongoDB (docker compose up -d mongo).
"""

from __future__ import annotations

import socket
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common import tasks  # noqa: E402
from dataproc import refresh_portwatch, task_runner  # noqa: E402

LOCAL_MONGO = "mongodb://localhost:27017"


def reachable(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("localhost", port)) == 0


needs_mongo = pytest.mark.skipif(not reachable(27017), reason="needs a local MongoDB (docker compose up -d mongo)")


@pytest.fixture
def db():
    from pymongo import MongoClient
    client = MongoClient(LOCAL_MONGO)
    name = f"tasks{int(time.time() * 1000)}"
    yield client[name]
    client.drop_database(name)
    client.close()


@pytest.mark.parametrize("task_type,args,env", [
    ("rm", {}, {}),                                                        # unknown type
    ("publish", {"start": "2026-01-01"}, {}),                              # missing end
    ("publish", {"start": "2026-01-01", "end": "2026-13-01"}, {}),         # not a date
    ("publish", {"start": "2026-02-01", "end": "2026-01-01"}, {}),         # start after end
    ("publish", {"start": "2026-01-01; rm -rf ~", "end": "2026-02-01"}, {}),
    ("check", {"start": "2026-01-01", "end": "2026-02-01"}, {}),           # check takes no dates
    ("publish", {"start": "2026-01-01", "end": "2026-02-01"}, {"PATH": "/tmp"}),
    ("publish", {"start": "2026-01-01", "end": "2026-02-01"}, {"SKIP_INGEST": "1 && reboot"}),
    ("ingest", {"start": "2026-01-01", "end": "2026-02-01"}, {"SPARK_EXECUTORS": "64"}),
    ("benchmark", {}, {"SIZES": "1 $(id)"}),
])
def test_invalid_tasks_are_rejected(task_type, args, env):
    with pytest.raises(ValueError):
        tasks.validate(task_type, args, env)
    with pytest.raises(ValueError):    # the runner re-checks documents read from Atlas
        tasks.command({"type": task_type, "args": args, "env": env}, "python3")


def test_command_is_fixed_script_plus_validated_values():
    argv, env = tasks.command({"type": "publish", "args": {"start": "2022-01-01", "end": "2026-12-06"},
                               "env": {"SKIP_INGEST": "1", "SPARK_EXECUTORS": "8"}}, "/venv/python")
    assert argv == ["bash", "dataproc/run_publish.sh", "2022-01-01", "2026-12-06"]
    assert env == {"SKIP_INGEST": "1", "SPARK_EXECUTORS": "8"}
    assert tasks.command({"type": "portwatch"}, "/venv/python")[0] == ["/venv/python", "dataproc/refresh_portwatch.py"]
    assert tasks.command({"type": "benchmark", "env": {"SIZES": "1 10"}}, "py")[0] == ["bash", "dataproc/run_benchmark.sh"]
    for spec in tasks.TASKS.values():
        assert (ROOT / spec["script"]).exists(), spec["script"]


@needs_mongo
def test_claim_cancel_and_stale(db):
    first = tasks.submit(db, "check", note="first")
    second = tasks.submit(db, "backtest", {"start": "2026-01-01", "end": "2026-02-01"})
    third = tasks.submit(db, "check")
    claimed = tasks.claim_next(db, "runner-a")
    assert claimed["_id"] == first and claimed["status"] == "running"      # oldest first
    assert tasks.cancel(db, third) == "cancelled"
    assert tasks.claim_next(db, "runner-b")["_id"] == second               # cancelled one is skipped
    assert tasks.claim_next(db, "runner-c") is None
    assert tasks.cancel(db, second) == "cancel_requested"
    assert tasks.heartbeat(db, second) == "cancel_requested"
    with pytest.raises(ValueError, match="already cancelled"):
        tasks.cancel(db, third)
    # the runner of `first` died: no heartbeat for longer than STALE_MINUTES
    old = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=tasks.STALE_MINUTES + 1)
    db[tasks.TASKS_COLLECTION].update_one({"_id": first}, {"$set": {"heartbeat_at": old}})
    assert tasks.fail_stale(db) == 1
    assert db[tasks.TASKS_COLLECTION].find_one({"_id": first})["status"] == "failed"
    assert tasks.heartbeat(db, first) is None


@needs_mongo
def test_daily_ingest_is_queued_once_per_day_after_the_day_is_complete(db):
    early = datetime(2026, 12, 8, 0, 30)        # before 01:00 UTC: 12-07 may still be incomplete
    assert tasks.schedule_due(db, early) == ["daily-ingest-2026-12-06"]
    morning = datetime(2026, 12, 8, 1, 5)
    assert tasks.schedule_due(db, morning) == ["daily-ingest-2026-12-07"]
    assert tasks.schedule_due(db, morning + timedelta(hours=5)) == []          # once per day
    doc = db[tasks.TASKS_COLLECTION].find_one({"_id": "daily-ingest-2026-12-07"})
    assert doc["type"] == "ingest" and doc["status"] == "pending" and doc["note"].startswith("scheduled")
    assert doc["args"] == {"start": "2026-12-01", "end": "2026-12-07"}          # 7-day lookback
    tasks.cancel(db, "daily-ingest-2026-12-07")
    assert tasks.schedule_due(db, morning + timedelta(hours=6)) == []           # a cancelled day stays cancelled
    assert tasks.command(doc, "py")[0] == ["bash", "dataproc/run_ingest.sh", "2026-12-01", "2026-12-07"]


def _fake_command(code: str):
    return lambda doc, python: ([sys.executable, "-c", code], {"MARK": "x"})


@needs_mongo
def test_runner_records_success_failure_cancel_and_rejection(db, tmp_path, monkeypatch):
    monkeypatch.setattr(task_runner.time, "sleep", lambda _s: None)
    # success: exit 0, the log tail is stored, extra env reaches the script
    monkeypatch.setattr(tasks, "command", _fake_command("import os; print('hello', os.environ['MARK'])"))
    ok_id = tasks.submit(db, "check")
    assert task_runner.run_task(db, tasks.claim_next(db, "r"), sys.executable, tmp_path, beat_seconds=0.2)
    doc = db[tasks.TASKS_COLLECTION].find_one({"_id": ok_id})
    assert doc["status"] == "succeeded" and doc["exit_code"] == 0 and "hello x" in doc["log_tail"]
    # failure: non-zero exit
    monkeypatch.setattr(tasks, "command", _fake_command("import sys; print('boom'); sys.exit(3)"))
    bad_id = tasks.submit(db, "check")
    assert not task_runner.run_task(db, tasks.claim_next(db, "r"), sys.executable, tmp_path, beat_seconds=0.2)
    doc = db[tasks.TASKS_COLLECTION].find_one({"_id": bad_id})
    assert doc["status"] == "failed" and doc["exit_code"] == 3 and "boom" in doc["log_tail"]
    # cancel while running: the runner stops the script at the next heartbeat
    monkeypatch.setattr(tasks, "command", _fake_command("import time; time.sleep(30)"))
    slow_id = tasks.submit(db, "check")
    claimed = tasks.claim_next(db, "r")
    tasks.cancel(db, slow_id)
    began = time.monotonic()
    assert not task_runner.run_task(db, claimed, sys.executable, tmp_path, beat_seconds=0.2)
    assert time.monotonic() - began < 20
    doc = db[tasks.TASKS_COLLECTION].find_one({"_id": slow_id})
    assert doc["status"] == "failed" and doc["error"] == "cancelled"
    # a document edited in Atlas to an unknown type is never run
    monkeypatch.undo()
    db[tasks.TASKS_COLLECTION].insert_one({"_id": "evil", "type": "shell", "args": {}, "env": {},
                                           "status": "pending", "created_at": datetime(2020, 1, 1)})
    assert not task_runner.run_task(db, tasks.claim_next(db, "r"), sys.executable, tmp_path)
    doc = db[tasks.TASKS_COLLECTION].find_one({"_id": "evil"})
    assert doc["status"] == "failed" and doc["error"].startswith("rejected")


@needs_mongo
def test_refresh_portwatch_uses_published_config_up_to_today(db, monkeypatch):
    config = {"period": {"start": "2026-01-01", "end": "2026-02-01", "portwatch_start": "2025-10-01",
                         "portwatch_end": "2026-02-01"},
              "rules": {}, "disruption": {}, "locations": [{"id": "suez", "portwatch_id": "chokepoint1"}]}
    db.snapshot_meta.insert_one({"_id": "current", "config_yaml": yaml.safe_dump(config)})
    seen = {}

    def fake_run(config_path, data_dir):
        seen.update(yaml.safe_load(Path(config_path).read_text())["period"])
        pd.DataFrame({"location_id": ["suez"] * 2, "date": pd.to_datetime(["2026-12-01", "2026-12-02"]),
                      "n_total": [50, 12], "smooth": [48.0, 40.0], "baseline": [49.0, 49.0],
                      "disrupted": [False, True]}).to_parquet(Path(data_dir) / "portwatch_daily.parquet")

    monkeypatch.setattr(refresh_portwatch.portwatch, "run", fake_run)
    assert refresh_portwatch.refresh(db) == 2
    assert seen["portwatch_end"] == datetime.now(timezone.utc).date().isoformat()
    assert seen["portwatch_start"] == "2025-10-01"
    assert db.traffic.find_one({"_id": "suez|2026-12-02"})["disrupted"] is True


@needs_mongo
def test_refresh_portwatch_without_snapshot_fails_clearly(db):
    with pytest.raises(RuntimeError, match="no published snapshot"):
        refresh_portwatch.refresh(db)
