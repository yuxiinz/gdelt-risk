# benchmark: scaling and engine comparison

English · [中文](README.zh.md)

Two questions, run on NYU Dataproc by [dataproc/run_benchmark.sh](../dataproc/run_benchmark.sh). Every timing is appended to `dataproc/benchmark/results.csv`.

**1. How does the full scoring job scale?** `batch/score_spark.py` on the 10 platform locations runs on:
- one machine: `local[16]` on the master node, which has 16 vCores and 56 GB, like every node;
- the cluster: YARN with 8 executors × 4 cores;
- and, on the 10% size, YARN with 2, 4, 8 and 16 executors (strong scaling).

**2. Does the engine matter for a scan-heavy step?** One subtask, defined once in [subtask.py](subtask.py) so that every engine computes the same thing:
- filter events by CAMEO category and event age;
- match them to the 10 locations (radius or FeatureID);
- count events and sum weights per location and day.

It runs on four engines, and [compare_subtask.py](compare_subtask.py) checks that the outputs agree row for row:

| Engine | Where | Input |
| --- | --- | --- |
| Spark, one machine | `local[16]` on the master | canonical Parquet in HDFS |
| Spark, cluster | YARN, 8 × 4 cores | canonical Parquet in HDFS |
| Dask | 16 processes on the master | a local copy of the same Parquet (copy timed separately) |
| Hadoop Streaming MapReduce | YARN | tab-separated text extracted by Spark (extract timed separately); Python mapper and reducer |

The full scoring logic (incident chaining, 30-day URL de-duplication, causal baselines) is not reimplemented in Dask or MapReduce. That would duplicate the most error-prone code for little insight, so the engine comparison is limited to this subtask.

**Sizes** are time spans of the canonical layer:

| Size | Span | Events (approx.) |
| --- | --- | --- |
| 1% | 18 days (2024-06-01 to 06-18) | about 3M |
| 10% | 6 months (2024-01 to 06) | about 33M |
| 100% | 2022-01 to 2026-11 | about 330M |

One-machine runs stop at 10%, where a single node already takes long.

```bash
python3 -m pip install --user "dask[dataframe]==2024.8.0"            # once, for the Dask engine
nohup env SIZES="1 10" dataproc/run_benchmark.sh > ~/benchmark.log 2>&1 &
nohup env SIZES="100" dataproc/run_benchmark.sh > ~/benchmark100.log 2>&1 &
```

**Checked locally** on the case-study data (2023-12-01 to 12-18): Spark, Dask and MapReduce (mapper | sort | reducer) give the same 35 rows.

**Caveats for the report**
- The master node and the cluster are shared with other students, so timings are noisy. Run when the cluster is quiet, and repeat the 10% runs.
- The first YARN job after an idle period waits several minutes for autoscaled nodes. The `wall_seconds` include it (and Spark start-up); `job_seconds` is the subtask itself.
- Dask runs on one node: the course cluster has no Dask scheduler on YARN. It reads a local copy because it has no HDFS client here.
