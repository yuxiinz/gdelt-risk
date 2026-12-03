"""Distributed GDELT ingest: download every 15-minute file of a date range on the executors
and write the canonical Parquet layer to HDFS (or any Spark-readable path).

Each task downloads, unzips and parses whole GDELT files with common.gdelt (the same
parser as the live producer), so archive and live records are identical. Nothing raw is
stored: GDELT itself is the permanent raw archive (re-download by URL).

Output (same layout as gdelt-history):
  {out}/canonical/gdelt_events/stream={english,translated}/dt=YYYY-MM-DD/part-*.parquet
  {out}/canonical/gdelt_mentions/stream=.../dt=.../part-*.parquet
  {out}/counts/gdelt_events/  and  {out}/counts/gdelt_mentions/
        one row per file: batch, stream, rows (-1 = failed after retries), missing

The events / mentions keep the pipeline's columns (common.gdelt.EVENT_KEEP / MENTION_KEEP)
plus `batch`, the 15-minute stamp. score_spark.py reads this directly:
  --events {out}/canonical/gdelt_events --mentions {out}/canonical/gdelt_mentions
  --counts {out}/counts/gdelt_events

Re-running a range overwrites only the days in that range (dynamic partition overwrite),
so a month-by-month backfill can be resumed or repaired.

    spark-submit --master yarn batch/ingest_spark.py --start 2023-12-01 --end 2023-12-31 \\
        --out hdfs:///user/$USER/gdelt-risk
    .venv/bin/python batch/ingest_spark.py --start 2023-12-15 --end 2023-12-15 --out /tmp/gdelt-risk
"""

from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from batch.score_spark import build_session  # noqa: E402
from common.gdelt import EVENT_KEEP, MENTION_KEEP, STREAMS  # noqa: E402

TABLES = {"events": ("export", EVENT_KEEP), "mentions": ("mentions", MENTION_KEEP)}


def stamps(start: date, end: date) -> list[str]:
    t, stop, out = datetime(start.year, start.month, start.day), datetime(end.year, end.month, end.day) + timedelta(days=1), []
    while t < stop:
        out.append(t.strftime("%Y%m%d%H%M%S"))
        t += timedelta(minutes=15)
    return out


def fetch_partition(table: str):
    """Runs on an executor: download each (stamp, stream) file and yield its rows plus one count row."""
    gdelt_name, keep = TABLES[table]

    def run(jobs):
        import requests
        from common.gdelt import EVENT_COLUMNS, MENTION_COLUMNS, fetch_table
        session = requests.Session()
        columns = EVENT_COLUMNS if table == "events" else MENTION_COLUMNS
        for stamp, stream in jobs:
            try:
                frame = fetch_table(session, stamp, STREAMS[stream], gdelt_name, columns)
            except Exception:  # noqa: BLE001 - fetch_table already retried; record the failure
                yield ("count", stamp, stream, -1, False, None)
                continue
            if frame is None:
                yield ("count", stamp, stream, 0, True, None)
                continue
            yield ("count", stamp, stream, len(frame), False, None)
            for values in frame[keep].itertuples(index=False, name=None):
                yield ("row", stamp, stream, 0, False, values)
    return run


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--tables", default="events,mentions")
    parser.add_argument("--streams", default="english,translated")
    parser.add_argument("--tasks", type=int, default=0, help="download tasks (default: 4 x default parallelism)")
    args = parser.parse_args()

    spark = build_session("gdelt-risk-ingest", None)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    sc = spark.sparkContext
    jobs = [(s, stream) for s in stamps(date.fromisoformat(args.start), date.fromisoformat(args.end))
            for stream in args.streams.split(",")]
    tasks = args.tasks or min(len(jobs), 4 * sc.defaultParallelism)
    out = args.out.rstrip("/")

    for table in args.tables.split(","):
        keep = TABLES[table][1]
        # MEMORY_AND_DISK: rows are used twice (data + counts); evicting them must spill to disk,
        # not trigger a second download.
        records = sc.parallelize(jobs, tasks).mapPartitions(fetch_partition(table)).persist(StorageLevel.MEMORY_AND_DISK)
        row_schema = T.StructType([T.StructField(c, T.StringType()) for c in keep])
        rows = records.filter(lambda r: r[0] == "row").map(lambda r: (*r[5], r[1], r[2]))
        frame = spark.createDataFrame(rows, T.StructType([*row_schema.fields, T.StructField("batch", T.StringType()),
                                                          T.StructField("stream", T.StringType())]))
        (frame.withColumn("dt", F.date_format(F.to_timestamp("batch", "yyyyMMddHHmmss"), "yyyy-MM-dd"))
         # one file per (stream, day): the NYU HDFS quota allows 300k files, and 8 years of
         # small files per task would exceed it (about 23k files this way for 2019-2026)
         .repartition("stream", "dt")
         .write.mode("overwrite").partitionBy("stream", "dt").parquet(f"{out}/canonical/gdelt_{table}"))
        counts = spark.createDataFrame(
            records.filter(lambda r: r[0] == "count").map(lambda r: Row(batch=r[1], stream=r[2], rows=r[3], missing=r[4])))
        (counts.withColumn("dt", F.date_format(F.to_timestamp("batch", "yyyyMMddHHmmss"), "yyyy-MM-dd"))
         .repartition("stream", "dt").write.mode("overwrite").partitionBy("stream", "dt")
         .parquet(f"{out}/counts/gdelt_{table}"))
        summary = counts.agg(F.count("*").alias("files"), F.sum(F.when(F.col("rows") > 0, F.col("rows"))).alias("rows"),
                             F.sum(F.col("missing").cast("int")).alias("missing"),
                             F.sum((F.col("rows") < 0).cast("int")).alias("failed")).first()
        print(f"{table}: {summary.files} files, {summary.rows} rows, {summary.missing} missing, "
              f"{summary.failed} failed (re-run the range to retry)", flush=True)
        records.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
