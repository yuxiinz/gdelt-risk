"""Live producer: when does a batch with a missing GDELT file go out?

  * all files present                         -> immediately
  * file absent, batch younger than skip grace -> wait
  * file absent, GDELT already published that kind of file for a later batch,
    batch older than the skip grace (10 min)   -> publish, file recorded as missing
  * file absent and GDELT not ahead            -> wait, up to the full grace (45 min)

GDELT is faked: no network, no Kafka.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from live import producer  # noqa: E402

FILES = producer.files_for(["english"])
GRACE, SKIP = timedelta(minutes=45), timedelta(minutes=10)


def stamp_minutes_ago(minutes: int) -> str:
    t = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    t = t.replace(minute=t.minute - t.minute % 15, second=0, microsecond=0)
    return t.strftime(producer.STAMP_FORMAT)


@pytest.fixture
def gdelt(monkeypatch):
    available: set[tuple[str, str]] = set()     # (stamp, table)

    def fake_fetch(session, stamp, prefix, table, columns):
        return pd.DataFrame({"GLOBALEVENTID": ["1"]}) if (stamp, table) in available else None
    monkeypatch.setattr(producer, "fetch_table", fake_fetch)
    return available


def run(stamp, latest, cache=None):
    return producer.try_batch(None, stamp, {} if cache is None else cache, GRACE, FILES, latest, SKIP)


def test_complete_batch_goes_out_at_once(gdelt):
    stamp = stamp_minutes_ago(0)
    gdelt.update({(stamp, "export"), (stamp, "mentions")})
    batch = run(stamp, stamp)
    assert batch is not None and batch[3] == [] and batch[4] == ""


def test_young_batch_waits_even_if_gdelt_is_ahead(gdelt):
    stamp = stamp_minutes_ago(-15)      # the next quarter hour: always younger than the 10-minute skip grace
    later = producer.stamp_after(stamp, 2)
    gdelt.update({(stamp, "mentions"), (later, "export"), (later, "mentions")})
    assert run(stamp, later) is None


def test_skipped_file_released_after_short_grace(gdelt):
    stamp = stamp_minutes_ago(20)
    later = producer.stamp_after(stamp, 2)
    gdelt.update({(stamp, "mentions"), (later, "export"), (later, "mentions")})
    cache = {}
    batch = run(stamp, later, cache)
    assert batch is not None
    assert batch[3] == ["english.export"] and batch[4] == "GDELT already published a later batch"
    assert (later, ("english", "", "export")) in cache          # reused when its turn comes


def test_waits_full_grace_when_gdelt_not_ahead(gdelt):
    stamp = stamp_minutes_ago(20)
    later = producer.stamp_after(stamp, 2)
    gdelt.update({(stamp, "mentions"), (later, "mentions")})   # the later export is missing too
    assert run(stamp, later) is None
    old = stamp_minutes_ago(50)
    gdelt.add((old, "mentions"))
    batch = run(old, later)
    assert batch is not None and batch[4] == "grace period over"


def test_publish_batch_raises_on_failed_kafka_future():
    import json

    class _FailFuture:
        def __init__(self, err=None):
            self.err = err

        def get(self, timeout=None):
            if self.err:
                raise self.err
            return "ok"

    class _FakeProducer:
        def __init__(self, fail_kind: str):
            self.fail_kind = fail_kind
            self.sent = []

        def send(self, topic, key=None, value=None):
            payload = json.loads(value.decode())
            self.sent.append(payload["kind"])
            err = RuntimeError("broker error") if payload["kind"] == self.fail_kind else None
            return _FailFuture(err)

        def flush(self):
            pass

    ev = pd.DataFrame([{c: "1" for c in producer.EVENT_KEEP}])
    mn = pd.DataFrame([{c: "1" for c in producer.MENTION_KEEP}])

    # If an event chunk fails, publish_batch must raise BEFORE sending the marker.
    p_ev = _FakeProducer("events")
    with pytest.raises(RuntimeError, match="broker error"):
        producer.publish_batch(p_ev, "gdelt.batches", "20240101000000", {"english": ev}, {"english": mn}, 1, [], ["english"])
    assert "marker" not in p_ev.sent

    # If the marker itself fails to ack, publish_batch must raise instead of advancing last_stamp.
    p_mk = _FakeProducer("marker")
    with pytest.raises(RuntimeError, match="broker error"):
        producer.publish_batch(p_mk, "gdelt.batches", "20240101000000", {"english": ev}, {"english": mn}, 1, [], ["english"])
    assert p_mk.sent[-1] == "marker"


def test_chunk_rows_splits_oversized_messages_by_byte_budget():
    import json

    big_url = "https://example.com/" + ("x" * 2800)
    rows = [{"GLOBALEVENTID": str(i), "MentionIdentifier": big_url} for i in range(60)]
    chunks = producer._chunk_rows(rows, max_rows=1500, max_bytes=50_000)
    assert len(chunks) > 1
    assert sum(len(c) for c in chunks) == 60
    assert all(len(json.dumps(c).encode("utf-8")) <= 50_200 for c in chunks)


def test_run_replay_emits_export_and_mentions_missing_flags(tmp_path):
    import json
    import types
    import pandas as pd

    ev_dir = tmp_path / "candidates" / "events" / "stream=english" / "dt=2024-01-01"
    mn_dir = tmp_path / "candidates" / "mentions" / "stream=english" / "dt=2024-01-01"
    cnt_ev = tmp_path / "counts" / "events" / "stream=english" / "dt=2024-01-01"
    cnt_mn = tmp_path / "counts" / "mentions" / "stream=english" / "dt=2024-01-01"
    for d in (ev_dir, mn_dir, cnt_ev, cnt_mn):
        d.mkdir(parents=True)

    pd.DataFrame(columns=[c for c in producer.EVENT_KEEP] + ["batch"]).to_parquet(ev_dir / "data.parquet", index=False)
    pd.DataFrame(columns=[c for c in producer.MENTION_KEEP] + ["batch"]).to_parquet(mn_dir / "data.parquet", index=False)
    pd.DataFrame([{"batch": "20240101000000", "rows": 0, "missing": True}]).to_parquet(cnt_ev / "data.parquet", index=False)
    pd.DataFrame([{"batch": "20240101000000", "rows": 0, "missing": True}]).to_parquet(cnt_mn / "data.parquet", index=False)

    markers = []

    class _AckFuture:
        def get(self, timeout=None):
            return "ok"

    class _CaptureProducer:
        def send(self, topic, key=None, value=None):
            payload = json.loads(value.decode())
            if payload["kind"] == "marker":
                markers.append(payload)
            return _AckFuture()

        def flush(self):
            pass

    args = types.SimpleNamespace(data=str(tmp_path), start="2024-01-01", end="2024-01-01", pace=0)
    producer.run_replay(args, _CaptureProducer(), "gdelt.batches", ["english"])
    first = next(m for m in markers if m["stamp"] == "20240101000000")
    assert sorted(first["missing"]) == ["english.export", "english.mentions"]

    cursor = tmp_path / "last_stamp.txt"
    cursor.write_text("20240101233000")
    markers.clear()
    producer.run_replay(args, _CaptureProducer(), "gdelt.batches", ["english"], cursor)
    producer.run_replay(args, _CaptureProducer(), "gdelt.batches", ["english"], cursor)
    assert [marker["stamp"] for marker in markers] == ["20240101234500"]
    assert cursor.read_text() == "20240101234500"


def test_ensure_topics_retries_when_deleted_topic_still_terminating(monkeypatch):
    from kafka.errors import TopicAlreadyExistsError

    calls = {"list": 0, "create": 0}

    class _FakeAdmin:
        def __init__(self, **_kw):
            pass

        def list_topics(self):
            calls["list"] += 1
            return []

        def create_topics(self, _topics):
            calls["create"] += 1
            if calls["create"] == 1:
                raise TopicAlreadyExistsError("marked for deletion")
            return None

        def close(self):
            pass

    monkeypatch.setattr(producer, "KafkaAdminClient", _FakeAdmin)
    monkeypatch.setattr(producer.time, "sleep", lambda _s: None)
    producer.ensure_topics("localhost:9092", "gdelt")
    assert calls["create"] == 2
