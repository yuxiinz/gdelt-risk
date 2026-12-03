"""Probe what the cluster provides, on the driver AND on the executors.

    spark-submit --master yarn --deploy-mode client dataproc/env_probe.py
    .venv/bin/python dataproc/env_probe.py            # locally, for comparison

Prints one JSON report. Everything the pipeline relies on is checked:
Python / Spark versions, pandas / pyarrow / numpy / yaml / requests on the executors
(applyInPandas and the ingest job run there), Arrow-based applyInPandas actually
working, outbound HTTPS to data.gdeltproject.org from the executors (decides whether
the ingest job can download directly), and each node's local time zone.
"""

from __future__ import annotations

import json
import os
import platform
import socket
import sys
import time


def node_report(_=None):
    report = {"host": socket.gethostname(), "python": platform.python_version(),
              "tz": time.tzname, "tz_env": os.environ.get("TZ")}
    for module in ("pandas", "pyarrow", "numpy", "yaml", "requests"):
        try:
            report[module] = __import__(module).__version__
        except Exception as error:  # noqa: BLE001
            report[module] = f"MISSING ({type(error).__name__})"
    try:
        import urllib.request
        with urllib.request.urlopen("https://data.gdeltproject.org/gdeltv2/lastupdate.txt", timeout=10) as r:
            report["gdelt_https"] = f"ok ({r.read().split()[2].decode().rsplit('/', 1)[1][:14]})"
    except Exception as error:  # noqa: BLE001
        report["gdelt_https"] = f"FAILED ({type(error).__name__}: {str(error)[:80]})"
    return [report]


def main() -> None:
    if "PYSPARK_GATEWAY_PORT" not in os.environ:
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from pyspark.sql import SparkSession
    builder = SparkSession.builder.appName("gdelt-risk-env-probe")
    if "PYSPARK_GATEWAY_PORT" not in os.environ:
        builder = builder.master("local[2]")
    spark = builder.getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    result = {"spark": spark.version, "master": sc.master, "default_parallelism": sc.defaultParallelism,
              "executor_memory": sc.getConf().get("spark.executor.memory", "default"),
              "driver": node_report()[0]}
    executors = sc.parallelize(range(8), 8).flatMap(node_report).collect()
    result["executors"] = list({json.dumps(r, sort_keys=True): r for r in executors}.values())

    try:
        import pandas as pd
        frame = spark.range(1000).selectExpr("id % 4 AS k", "CAST(id AS DOUBLE) AS v")
        out = frame.groupBy("k").applyInPandas(lambda g: pd.DataFrame({"k": [g.k.iloc[0]], "n": [len(g)]}),
                                               "k long, n long").collect()
        result["applyInPandas"] = "ok" if sorted(r.n for r in out) == [250] * 4 else f"WRONG {out}"
    except Exception as error:  # noqa: BLE001
        result["applyInPandas"] = f"FAILED ({type(error).__name__}: {str(error)[:200]})"
    result["session_time_zone"] = spark.conf.get("spark.sql.session.timeZone")
    print("=== ENV PROBE REPORT ===")
    print(json.dumps(result, indent=1, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
