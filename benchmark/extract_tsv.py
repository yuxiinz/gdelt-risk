"""Write the subtask's input columns as tab-separated text for Hadoop Streaming, which reads text
lines, not Parquet. A preparation step for the MapReduce run, timed separately.

    dataproc/submit.sh benchmark/extract_tsv.py --events hdfs://.../gdelt_events --size 10 --out hdfs://.../tsv_10
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from batch.score_spark import build_session  # noqa: E402
from benchmark.subtask import COLUMNS, SIZES  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", required=True)
    parser.add_argument("--size", choices=list(SIZES))
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--out", required=True)
    parser.add_argument("--files", type=int, default=32, help="output files = MapReduce input splits")
    args = parser.parse_args()
    start, end = SIZES[args.size] if args.size else (args.start, args.end)
    lo, hi = start.replace("-", "") + "000000", end.replace("-", "") + "234500"
    spark = build_session("gdelt-risk-bench-extract", None)
    line = F.concat_ws("\t", *[F.coalesce(F.regexp_replace(F.col(c), "[\t\n]", " "), F.lit("")) for c in COLUMNS])
    (spark.read.parquet(args.events).where((F.col("batch") >= lo) & (F.col("batch") <= hi))
     .select(line.alias("value")).repartition(args.files).write.mode("overwrite").text(args.out))
    spark.stop()


if __name__ == "__main__":
    main()
