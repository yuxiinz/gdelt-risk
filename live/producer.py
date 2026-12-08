"""Publish GDELT 15-minute batches to Kafka, one batch at a time, in timestamp order.

Topic gdelt.batches, ONE partition, three message kinds in one totally ordered log:
  kind=events    one message per chunk of up to CHUNK rows of one events file
  kind=mentions  same for mentions files
  kind=marker    one message per batch AFTER its events and mentions are acked:
                 {"stamp", "global_events", "missing"}. The scorer scores a batch only
                 when its marker arrives, so a batch is never scored half-read.
Why one topic: Kafka orders messages only within a partition. With separate topics a
consumer can read batch t's mentions or marker before its events (seen in testing:
Spark splits each micro-batch's quota across topics by backlog). Other consumers
(archive, embeddings) subscribe to the same topic in their own group and filter by kind.

Per batch the order is: events (each configured stream) -> flush -> mentions -> flush -> marker.
Streams come from the config's `streams` key (default both); the marker lists them and its
global_events counts only those streams, so the scorer can refuse a mismatched producer.

Modes:
  live    Poll GDELT's lastupdate.txt. Publish every batch after the last published one,
          so a missed poll is caught up instead of lost (the old producer only took the
          latest file). Progress is kept in --state.
  replay  Publish a historical range from the slice's filtered parquet files (or any
          archive with the same columns), with markers carrying the true global counts.
          Used for demos and for the live == batch test.

    .venv/bin/python live/producer.py live --bootstrap localhost:9092
    .venv/bin/python live/producer.py replay --start 2023-11-15 --end 2023-12-20
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests
import yaml
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common.config import load_config  # noqa: E402
from common.gdelt import (EVENT_COLUMNS, EVENT_KEEP, MENTION_COLUMNS, MENTION_KEEP,  # noqa: E402
                          STAMP_FORMAT, STREAMS, config_streams, fetch_table, latest_stamp, stamp_after)
from common.score_store import DEFAULT_TOPIC_PREFIX  # noqa: E402

CHUNK = 1500   # max rows per message
MAX_CHUNK_BYTES = 1_500_000   # serialized JSON size budget well under Kafka's 4 MB max_request_size


def _chunk_rows(rows: list[dict], max_rows: int = CHUNK, max_bytes: int = MAX_CHUNK_BYTES) -> list[list[dict]]:
    """Split rows into chunks respecting both max row count and max serialized JSON payload size."""
    if not rows:
        return [[]]
    chunks: list[list[dict]] = []
    cur: list[dict] = []
    cur_bytes = 0
    for row in rows:
        row_bytes = len(json.dumps(row).encode("utf-8")) + 2
        if cur and (len(cur) >= max_rows or cur_bytes + row_bytes > max_bytes):
            chunks.append(cur)
            cur = []
            cur_bytes = 0
        cur.append(row)
        cur_bytes += row_bytes
    if cur:
        chunks.append(cur)
    return chunks


def topic_name(prefix: str) -> str:
    return f"{prefix}.batches"


def ensure_topics(bootstrap: str, prefix: str) -> None:
    topic = topic_name(prefix)
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        for attempt in range(10):
            if topic in admin.list_topics():
                return
            try:
                admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
                return
            except TopicAlreadyExistsError:
                # May mean topic already exists, or is still terminating after delete_topics().
                if topic in admin.list_topics():
                    return
                if attempt == 9:
                    raise
            except KafkaError:
                if attempt == 9:
                    raise
            time.sleep(0.5)
    finally:
        admin.close()


def build_producer(bootstrap: str) -> KafkaProducer:
    return KafkaProducer(bootstrap_servers=bootstrap, acks="all", retries=5, compression_type="gzip",
                         linger_ms=20, max_request_size=4 * 1024 * 1024,
                         )


def publish_batch(producer: KafkaProducer, topic: str, stamp: str,
                  events: dict[str, pd.DataFrame], mentions: dict[str, pd.DataFrame],
                  global_events: int, missing: list[str], streams: list[str]) -> int:
    sent = 0
    for table, frames, keep in (("events", events, EVENT_KEEP), ("mentions", mentions, MENTION_KEEP)):
        futures = []
        for stream, frame in frames.items():
            rows = frame[keep].to_dict(orient="records")
            chunks = _chunk_rows(rows)
            for index, chunk in enumerate(chunks):
                futures.append(producer.send(
                    topic, key=stamp.encode(),
                    value=json.dumps({"kind": table, "stamp": stamp, "stream": stream, "chunk": index,
                                      "n_chunks": len(chunks), "rows": chunk}).encode()))
                sent += len(chunk)
        producer.flush()   # all events of the batch are durable before any mention / the marker
        for fut in futures:
            fut.get(timeout=30)
    marker_future = producer.send(topic, key=stamp.encode(), value=json.dumps({
        "kind": "marker", "stamp": stamp, "global_events": int(global_events), "missing": missing, "streams": streams,
        "produced_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}).encode())
    producer.flush()
    marker_future.get(timeout=30)
    return sent


# ---------------------------------------------------------------- live
#
# What the real feed does (observed on 2026-12-03):
#   * stamps can be AHEAD of the wall clock (05:15 published at 05:05 UTC);
#   * the translated stream lags the English one (lastupdate-translation at 05:00 vs 05:15);
#   * a file listed in lastupdate can return 404 for a while, and some files arrive late
#     (English events for 04:45 / 05:00 missing while their mentions were already there).
# So a 404 is NOT "missing" until the batch is older than --grace-minutes. Exception (seen on
# 2026-12-04: English events for 00:15, 00:30, 00:45 never appeared while 01:00 did): once
# GDELT has published the same kind of file for a LATER batch, a file still absent after
# --skip-grace-minutes is treated as skipped, so one gap no longer delays every batch behind it
# by the full grace period. Late files are picked up anyway by the next batch run on the cluster.
# Batches are published strictly in order; a batch waits until all four files are there or the grace
# period has passed, then goes out with the still-absent files listed in `missing`.
# With streams: [english] the translated files are never waited for.


def files_for(streams: list[str]) -> list[tuple[str, str, str]]:
    return [(stream, STREAMS[stream], table) for stream in streams for table in ("export", "mentions")]


def stamp_time(stamp: str) -> datetime:
    return datetime.strptime(stamp, STAMP_FORMAT).replace(tzinfo=timezone.utc)


def write_cursor(state: Path, stamp: str) -> None:
    state.parent.mkdir(parents=True, exist_ok=True)
    pending = state.with_name(state.name + ".tmp")
    pending.write_text(stamp, encoding="utf-8")
    pending.replace(state)


def moved_on(session: requests.Session, stamp: str, latest: str | None, job: tuple, cache: dict) -> bool:
    """Has GDELT already published this kind of file (stream, table) for a later batch?
    Checks the latest listed batch; a file found there is cached for when its turn comes."""
    if latest is None or latest <= stamp:
        return False
    if (latest, job) not in cache:
        frame = fetch_table(session, latest, job[1], job[2], EVENT_COLUMNS if job[2] == "export" else MENTION_COLUMNS)
        if frame is None:
            return False
        cache[(latest, job)] = frame
    return True


def try_batch(session: requests.Session, stamp: str, cache: dict, grace: timedelta, files: list,
              latest: str | None = None, skip_grace: timedelta | None = None):
    """Fetch what is not cached yet. Returns (events, mentions, global_events, missing, reason)
    when the batch is complete, past `grace`, or past `skip_grace` with GDELT already ahead for
    every absent file; otherwise None (keep waiting)."""
    todo = [job for job in files if (stamp, job) not in cache]
    with ThreadPoolExecutor(4) as pool:
        frames = list(pool.map(lambda job: fetch_table(
            session, stamp, job[1], job[2], EVENT_COLUMNS if job[2] == "export" else MENTION_COLUMNS), todo))
    for job, frame in zip(todo, frames):
        if frame is not None:
            cache[(stamp, job)] = frame
    absent = [job for job in files if (stamp, job) not in cache]
    age = datetime.now(timezone.utc) - stamp_time(stamp)
    reason = ""
    if absent:
        if age > grace:
            reason = "grace period over"
        elif (skip_grace is not None and age > skip_grace
              and all(moved_on(session, stamp, latest, job, cache) for job in absent)):
            reason = "GDELT already published a later batch"
        else:
            return None
    events, mentions, global_events = {}, {}, 0
    for stream, prefix, table in files:
        columns = EVENT_COLUMNS if table == "export" else MENTION_COLUMNS
        frame = cache.pop((stamp, (stream, prefix, table)), pd.DataFrame(columns=columns))
        if table == "export":
            events[stream] = frame
            global_events += len(frame)
        else:
            mentions[stream] = frame
    return events, mentions, global_events, [f"{s}.{t}" for s, _, t in absent], reason


def run_live(args, producer, topic, streams: list[str]) -> None:
    files = files_for(streams)
    state = Path(args.state)
    session = requests.Session()
    grace = timedelta(minutes=args.grace_minutes)
    skip_grace = timedelta(minutes=args.skip_grace_minutes)
    cache: dict = {}
    while True:
        try:
            latest = max(latest_stamp(session, stream) for stream in streams)
            last = state.read_text().strip() if state.exists() else stamp_after(latest, -1)
            stamp = stamp_after(last)
            while stamp <= latest:
                batch = try_batch(session, stamp, cache, grace, files, latest, skip_grace)
                if batch is None:
                    print(f"{stamp}: waiting for files (GDELT not ahead yet, or under "
                          f"{args.skip_grace_minutes} min old; at most {args.grace_minutes} min)", flush=True)
                    break
                events, mentions, global_events, missing, reason = batch
                sent = publish_batch(producer, topic, stamp, events, mentions, global_events, missing, streams)
                write_cursor(state, stamp)
                lag = (datetime.now(timezone.utc) - stamp_time(stamp)).total_seconds() / 60
                print(f"{stamp}: {sent} rows, global {global_events}, missing {missing or '-'}, "
                      f"published {lag:.0f} min after stamp"
                      + (f" ({reason})" if reason else ""), flush=True)
                stamp = stamp_after(stamp)
        except Exception as error:  # noqa: BLE001 - keep polling; the next loop resumes from state
            print(f"poll failed: {type(error).__name__}: {error}", flush=True)
        time.sleep(args.poll_seconds)


# ---------------------------------------------------------------- replay

def run_replay(args, producer, topic, streams: list[str], state: Path | None = None) -> None:
    data = Path(args.data)
    lo = args.start.replace("-", "") + "000000" if args.start else ""
    hi = (datetime.fromisoformat(args.end) + timedelta(days=1)).strftime(STAMP_FORMAT)
    if state is not None:
        lo = max(lo, stamp_after(state.read_text(encoding="utf-8").strip()))
    if lo >= hi:
        print("Replay already complete.", flush=True)
        return
    window = [("batch", ">=", lo), ("batch", "<", hi), ("stream", "in", streams)]
    events = pd.read_parquet(data / "candidates" / "events", filters=window)
    mentions = pd.read_parquet(data / "candidates" / "mentions", filters=window)
    counts = pd.read_parquet(data / "counts" / "events", filters=window)
    counts["stream"] = counts["stream"].astype(str)
    mn_counts_dir = data / "counts" / "mentions"
    mn_counts = pd.read_parquet(mn_counts_dir, filters=window) if mn_counts_dir.exists() else None
    if mn_counts is not None:
        mn_counts["stream"] = mn_counts["stream"].astype(str)
    for frame in (events, mentions):
        frame["stream"] = frame["stream"].astype(str)
    global_by_stamp = counts[counts["rows"] > 0].groupby("batch")["rows"].sum()
    missing_by_stamp: dict[str, list[str]] = {}
    for frame, suffix in ((counts, "export"), (mn_counts, "mentions")):
        if frame is None or frame.empty:
            continue
        if "missing" in frame.columns:
            miss = frame["missing"]
            is_missing = miss.fillna(False).astype(bool) | (miss.isna() & (frame["rows"] <= 0)) | (frame["rows"] < 0)
        else:
            is_missing = frame["rows"] <= 0
        for stamp, stream in frame.loc[is_missing, ["batch", "stream"]].itertuples(index=False):
            missing_by_stamp.setdefault(str(stamp), []).append(f"{stream}.{suffix}")
    ev_groups = {k: g for k, g in events.groupby(["batch", "stream"])}
    mn_groups = {k: g for k, g in mentions.groupby(["batch", "stream"])}
    empty_e, empty_m = pd.DataFrame(columns=EVENT_KEEP), pd.DataFrame(columns=MENTION_KEEP)

    stamp, n, began = lo, 0, time.time()
    while stamp < hi:
        ev = {s: ev_groups.get((stamp, s), empty_e) for s in streams}
        mn = {s: mn_groups.get((stamp, s), empty_m) for s in streams}
        publish_batch(producer, topic, stamp, ev, mn, int(global_by_stamp.get(stamp, 0)),
                      list(missing_by_stamp.get(stamp, [])), streams)
        if state is not None:
            write_cursor(state, stamp)
        n += 1
        if n % 500 == 0:
            print(f"replayed {n} batches up to {stamp} ({n / (time.time() - began):.0f}/s)", flush=True)
        if args.pace:
            time.sleep(args.pace)
        stamp = stamp_after(stamp)
    print(f"replay done: {n} batches", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("mode", choices=["live", "replay"])
    parser.add_argument("--config", help="the scorer's config; its `streams` key picks the GDELT streams "
                        "(default: both)")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--topic-prefix", default=os.environ.get("RISK_TOPIC_PREFIX", DEFAULT_TOPIC_PREFIX))
    parser.add_argument("--state", default=str(ROOT / "live" / "state" / "last_stamp.txt"))
    parser.add_argument("--require-state", action="store_true",
                        help="require a saved cursor and resume from it")
    parser.add_argument("--poll-seconds", type=int, default=60)
    parser.add_argument("--grace-minutes", type=int, default=45,
                        help="live: how long to wait for a late file before recording it as missing")
    parser.add_argument("--skip-grace-minutes", type=int, default=10,
                        help="live: shorter wait once GDELT has published the same kind of file for a later batch")
    parser.add_argument("--data", default=str(ROOT / "slice_red_sea" / "data"), help="replay source")
    parser.add_argument("--start", help="replay start date (inclusive)")
    parser.add_argument("--end", help="replay end date (inclusive)")
    parser.add_argument("--pace", type=float, default=0.0, help="replay: seconds to sleep between batches")
    args = parser.parse_args()

    state = Path(args.state) if args.require_state else None
    if state is not None:
        try:
            stamp_time(state.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            parser.error(f"{state} has no valid cursor. Initialize the live state before starting the producer.")
    if args.mode == "replay" and (not args.end or (not args.start and state is None)):
        parser.error("replay needs --end and either --start or --require-state")
    streams = config_streams(load_config(args.config) if args.config else {})
    print(f"streams: {', '.join(streams)}", flush=True)
    ensure_topics(args.bootstrap, args.topic_prefix)
    producer = build_producer(args.bootstrap)
    topic = topic_name(args.topic_prefix)
    try:
        if args.mode == "live":
            run_live(args, producer, topic, streams)
        else:
            run_replay(args, producer, topic, streams, state)
    finally:
        producer.close()


if __name__ == "__main__":
    main()
