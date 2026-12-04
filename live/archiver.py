"""Independent Kafka consumer group that archives live GDELT batches into canonical Parquet.

Demonstrates multi-consumer fan-out on the single ordered `{topic_prefix}.batches` topic:
  * Consumer group 1 (`stream/scorer.py`): real-time scoring -> Redis / MongoDB.
  * Consumer group 2 (`live/archiver.py`, `--group gdelt-archive`): independent archival of
    events, mentions and batch counts in the same canonical layout as `batch/ingest_spark.py`.

Each batch is written per-stamp (`batch_<stamp>.parquet`, atomic temp-then-rename) only when
its `marker` arrives, and the Kafka offset is committed only after the files hit disk.
Replaying a batch after a crash overwrites the same stamp file idempotently.

    .venv/bin/python live/archiver.py --out live/run/archive
    .venv/bin/python live/archiver.py --out /tmp/arch --once
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import pandas as pd
from kafka import KafkaConsumer, OffsetAndMetadata, TopicPartition

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common.gdelt import EVENT_KEEP, MENTION_KEEP  # noqa: E402
from common.score_store import DEFAULT_TOPIC_PREFIX  # noqa: E402
from live.producer import ensure_topics, topic_name  # noqa: E402


def write_parquet_atomic(frame: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.tmp")
    frame.to_parquet(tmp, index=False)
    tmp.replace(path)


class BatchArchiver:
    """Buffers chunks per stamp until its marker arrives, then flushes canonical Parquet."""

    def __init__(self, out_dir: Path) -> None:
        self.out = out_dir
        self.events: dict[tuple[str, str], dict[int, list[dict]]] = defaultdict(dict)
        self.mentions: dict[tuple[str, str], dict[int, list[dict]]] = defaultdict(dict)
        self.expected: dict[tuple[str, str, str], int] = {}
        self.seen_streams: dict[str, set[str]] = defaultdict(set)
        self.archived = 0

    def handle(self, message: dict) -> bool:
        """Process one decoded JSON envelope. Returns True when a batch marker was committed."""
        kind = message.get("kind")
        stamp = message.get("stamp")
        if not stamp:
            return False
        if kind == "events":
            stream = message["stream"]
            self.seen_streams[stamp].add(stream)
            self.events[(stamp, stream)][int(message.get("chunk", 0))] = message.get("rows", [])
            if message.get("n_chunks") is not None:
                self.expected[("events", stamp, stream)] = int(message["n_chunks"])
            return False
        if kind == "mentions":
            stream = message["stream"]
            self.seen_streams[stamp].add(stream)
            self.mentions[(stamp, stream)][int(message.get("chunk", 0))] = message.get("rows", [])
            if message.get("n_chunks") is not None:
                self.expected[("mentions", stamp, stream)] = int(message["n_chunks"])
            return False
        if kind == "marker":
            self.flush_stamp(stamp, message)
            return True
        return False

    @staticmethod
    def _frame(chunks: dict[int, list[dict]], columns: list[str], stamp: str) -> pd.DataFrame:
        rows = [row for idx in sorted(chunks) for row in chunks[idx]]
        frame = pd.DataFrame(rows, columns=columns) if rows else pd.DataFrame(columns=columns)
        for col in columns:
            frame[col] = frame[col].astype("string")
        frame["batch"] = pd.Series([stamp] * len(frame), dtype="string")
        return frame

    def flush_stamp(self, stamp: str, marker: dict) -> None:
        dt = datetime.strptime(stamp, "%Y%m%d%H%M%S").strftime("%Y-%m-%d")
        streams = list(marker.get("streams") or sorted(self.seen_streams.get(stamp, ())))
        missing = set(marker.get("missing") or ())
        for stream in streams:
            for table, store in (("events", self.events), ("mentions", self.mentions)):
                chunks = store.get((stamp, stream), {})
                exp = self.expected.get((table, stamp, stream))
                if exp is None or set(chunks) != set(range(exp)):
                    raise RuntimeError(f"incomplete {table} chunks for {stamp}/{stream}: "
                                       f"got {sorted(chunks)}, expected 0..{(exp or 0) - 1}")
        for stream in streams:
            ev_chunks = self.events.pop((stamp, stream), {})
            mn_chunks = self.mentions.pop((stamp, stream), {})
            self.expected.pop(("events", stamp, stream), None)
            self.expected.pop(("mentions", stamp, stream), None)
            ev_df = self._frame(ev_chunks, EVENT_KEEP, stamp)
            mn_df = self._frame(mn_chunks, MENTION_KEEP, stamp)
            write_parquet_atomic(ev_df, self.out / "canonical" / "gdelt_events" / f"stream={stream}" / f"dt={dt}" / f"batch_{stamp}.parquet")
            write_parquet_atomic(mn_df, self.out / "canonical" / "gdelt_mentions" / f"stream={stream}" / f"dt={dt}" / f"batch_{stamp}.parquet")
            ev_count = pd.DataFrame([{"batch": stamp, "rows": len(ev_df), "missing": f"{stream}.export" in missing}])
            mn_count = pd.DataFrame([{"batch": stamp, "rows": len(mn_df), "missing": f"{stream}.mentions" in missing}])
            write_parquet_atomic(ev_count, self.out / "counts" / "gdelt_events" / f"stream={stream}" / f"dt={dt}" / f"batch_{stamp}.parquet")
            write_parquet_atomic(mn_count, self.out / "counts" / "gdelt_mentions" / f"stream={stream}" / f"dt={dt}" / f"batch_{stamp}.parquet")
        self.seen_streams.pop(stamp, None)
        self.archived += 1


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--topic-prefix", default=os.environ.get("RISK_TOPIC_PREFIX", DEFAULT_TOPIC_PREFIX))
    parser.add_argument("--group", default="gdelt-archive")
    parser.add_argument("--out", type=Path, default=ROOT / "live" / "run" / "archive")
    parser.add_argument("--once", action="store_true", help="drain currently available Kafka messages, then exit")
    args = parser.parse_args()

    topic = topic_name(args.topic_prefix)
    ensure_topics(args.bootstrap, args.topic_prefix)
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=args.bootstrap,
        group_id=args.group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        consumer_timeout_ms=2000 if args.once else 5000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    running = True

    def stop(_sig, _frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    archiver = BatchArchiver(args.out)
    try:
        while running:
            records = consumer.poll(timeout_ms=1000)
            if not records:
                if args.once:
                    break
                continue
            for _, messages in records.items():
                for msg in messages:
                    if archiver.handle(msg.value):
                        tp = TopicPartition(msg.topic, msg.partition)
                        consumer.commit({tp: OffsetAndMetadata(msg.offset + 1, "")})
                        if archiver.archived % 20 == 0 or args.once:
                            print(f"archived batch {msg.value['stamp']} (total {archiver.archived})", flush=True)
    finally:
        consumer.close()
        print(f"archiver stopped ({archiver.archived} batches archived to {args.out})", flush=True)


if __name__ == "__main__":
    main()
