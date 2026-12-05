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
import os
import sys
from datetime import date, datetime, timedelta, timezone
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


def _hadoop_fs(spark, path_str: str):
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path_str)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(hpath.toUri(), spark.sparkContext._jsc.hadoopConfiguration())
    return fs, jvm.org.apache.hadoop.fs.Path


def _delete_hadoop_path(spark, path_str: str) -> None:
    fs, HPath = _hadoop_fs(spark, path_str)
    p = HPath(path_str)
    if fs.exists(p):
        fs.delete(p, True)


def _expected_partitions(start: date, end: date, streams: list[str]) -> list[str]:
    days = []
    cur = start
    while cur <= end:
        days.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)
    return [f"stream={s}/dt={d}" for s in streams for d in days]


def _newly_missing(spark, staged_counts, out: str, table: str, start: date, end: date) -> set[tuple[str, str]]:
    """(table, "stream=S/dt=D") partitions where this run saw more upstream-missing files than the
    existing counts record: a transient GDELT 404, so the previously downloaded day is kept."""
    path = f"{out}/counts/gdelt_{table}"
    fs, HPath = _hadoop_fs(spark, path)
    if not fs.exists(HPath(path)):
        return set()
    old = (spark.read.parquet(path).withColumn("dt", F.col("dt").cast("string"))
           .where(F.col("dt").between(str(start), str(end))))

    def per_day(df, name):
        return df.groupBy("stream", "dt").agg(F.sum(F.col("missing").cast("int")).alias(name))
    worse = (per_day(staged_counts, "new_missing").join(per_day(old, "old_missing"), ["stream", "dt"])
             .where(F.col("new_missing") > F.col("old_missing")).select("stream", "dt").collect())
    return {(table, f"stream={r.stream}/dt={r.dt}") for r in worse}


def _promote_staged(spark, stage: str, out: str, tables: list[str], streams: list[str],
                    start: date, end: date, keep: set[tuple[str, str]] = frozenset()) -> None:
    """Atomically promote staged partitions into canonical/ and counts/ with full backup & rollback.

    Uses the full expected (stream, dt) grid so a re-run day with 0 rows deletes any stale
    non-empty canonical partition rather than leaving old events paired with new zero counts.
    Partitions in `keep` (table, rel) are left as they are, in both layers.
    """
    fs, HPath = _hadoop_fs(spark, out)
    backup = f"{out}/_backup_{datetime.now(timezone.utc):%Y%m%d%H%M%S}_{os.getpid()}"
    rels = _expected_partitions(start, end, streams)
    backed_up: list[tuple] = []   # (bak_path, dst_path)
    promoted: list = []           # dst_path moved from stage
    try:
        for table in tables:
            for layer in (f"canonical/gdelt_{table}", f"counts/gdelt_{table}"):
                for rel in rels:
                    if (table, rel) in keep:
                        continue
                    dst = HPath(f"{out}/{layer}/{rel}")
                    if fs.exists(dst):
                        bak = HPath(f"{backup}/{layer}/{rel}")
                        fs.mkdirs(bak.getParent())
                        if not fs.rename(dst, bak):
                            raise RuntimeError(f"failed to back up {dst} -> {bak}")
                        backed_up.append((bak, dst))
                    src = HPath(f"{stage}/{layer}/{rel}")
                    if fs.exists(src):
                        fs.mkdirs(dst.getParent())
                        if not fs.rename(src, dst):
                            raise RuntimeError(f"failed to promote staged partition {src} -> {dst}")
                        promoted.append(dst)
    except Exception:
        rollback_ok = True
        for dst in reversed(promoted):
            if fs.exists(dst) and not fs.delete(dst, True):
                rollback_ok = False
        for bak, dst in reversed(backed_up):
            fs.mkdirs(dst.getParent())
            if fs.exists(bak) and not fs.exists(dst):
                if not fs.rename(bak, dst):
                    rollback_ok = False
        if rollback_ok:
            _delete_hadoop_path(spark, backup)
        else:
            print(f"WARNING: rollback could not restore every partition; backup kept at {backup}",
                  file=sys.stderr, flush=True)
        raise
    _delete_hadoop_path(spark, backup)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--tables", default="events,mentions")
    parser.add_argument("--streams", default="english,translated")
    parser.add_argument("--tasks", type=int, default=0, help="download tasks (default: 4 x default parallelism)")
    args = parser.parse_args()

    start_date, end_date = date.fromisoformat(args.start), date.fromisoformat(args.end)
    today_utc = datetime.now(timezone.utc).date()
    if end_date >= today_utc:
        sys.exit(f"refusing to ingest unfinished UTC date {end_date} (must be < today {today_utc}); "
                 f"let the live feed cover {today_utc} onward")
    spark = build_session("gdelt-risk-ingest", None)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    sc = spark.sparkContext
    streams = args.streams.split(",")
    jobs = [(s, stream) for s in stamps(start_date, end_date) for stream in streams]
    tasks = args.tasks or min(len(jobs), 4 * sc.defaultParallelism)
    out = args.out.rstrip("/")
    tables = args.tables.split(",")
    stage = f"{out}/_staging_{datetime.now(timezone.utc):%Y%m%d%H%M%S}_{os.getpid()}"
    keep_partitions: set[tuple[str, str]] = set()   # partitions whose existing data beats this run (new 404s)

    for table in tables:
        cols = TABLES[table][1]
        # MEMORY_AND_DISK: rows are used twice (data + counts); evicting them must spill to disk,
        # not trigger a second download.
        records = sc.parallelize(jobs, tasks).mapPartitions(fetch_partition(table)).persist(StorageLevel.MEMORY_AND_DISK)
        row_schema = T.StructType([T.StructField(c, T.StringType()) for c in cols])
        rows = records.filter(lambda r: r[0] == "row").map(lambda r: (*r[5], r[1], r[2]))
        frame = spark.createDataFrame(rows, T.StructType([*row_schema.fields, T.StructField("batch", T.StringType()),
                                                          T.StructField("stream", T.StringType())]))
        (frame.withColumn("dt", F.date_format(F.to_timestamp("batch", "yyyyMMddHHmmss"), "yyyy-MM-dd"))
         # one file per (stream, day): the NYU HDFS quota allows 300k files, and 8 years of
         # small files per task would exceed it (about 23k files this way for 2019-2026)
         .repartition("stream", "dt")
         .write.mode("overwrite").partitionBy("stream", "dt").parquet(f"{stage}/canonical/gdelt_{table}"))
        counts = spark.createDataFrame(
            records.filter(lambda r: r[0] == "count").map(lambda r: Row(batch=r[1], stream=r[2], rows=r[3], missing=r[4])))
        counts = counts.withColumn("dt", F.date_format(F.to_timestamp("batch", "yyyyMMddHHmmss"), "yyyy-MM-dd"))
        (counts.repartition("stream", "dt").write.mode("overwrite").partitionBy("stream", "dt")
         .parquet(f"{stage}/counts/gdelt_{table}"))
        summary = counts.agg(F.count("*").alias("files"), F.sum(F.when(F.col("rows") > 0, F.col("rows"))).alias("rows"),
                             F.sum(F.col("missing").cast("int")).alias("missing"),
                             F.sum((F.col("rows") < 0).cast("int")).alias("failed")).first()
        print(f"{table}: {summary.files} files, {summary.rows} rows, {summary.missing} missing, "
              f"{summary.failed} failed (re-run the range to retry)", flush=True)
        newly_missing = _newly_missing(spark, counts, out, table, start_date, end_date)
        if newly_missing:
            print(f"WARNING: {table}: GDELT returned 404 for files already downloaded before; keeping the "
                  f"existing data for {', '.join(sorted(rel for _, rel in newly_missing))} (re-run later)",
                  file=sys.stderr, flush=True)
        keep_partitions |= newly_missing
        records.unpersist()
        if summary.failed:
            _delete_hadoop_path(spark, stage)
            spark.stop()
            sys.exit(f"ingest failed for {summary.failed} {table} file(s); staged output discarded so canonical/counts are untouched")
    _promote_staged(spark, stage, out, tables, streams, start_date, end_date, keep_partitions)
    _delete_hadoop_path(spark, stage)
    spark.stop()


if __name__ == "__main__":
    main()
