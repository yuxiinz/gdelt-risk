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
