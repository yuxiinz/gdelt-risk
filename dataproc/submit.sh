#!/usr/bin/env bash
# spark-submit wrapper for the cluster (YARN, client mode: the driver runs where you are).
# If dataproc/build_env.sh has produced dataproc/env.tar.gz, that Python environment is
# shipped to every executor and used by the driver too; otherwise the cluster's Python is used.
#   dataproc/submit.sh batch/score_spark.py --config ... --out hdfs:///user/$USER/...
set -euo pipefail
cd "$(dirname "$0")/.."
# NYU Dataproc defaults give every job only 2 executors x 1 core x 2 GB (dynamic allocation off).
# Defaults here: 4 executors x 2 cores x 4 GB (8 cores, 16 GB: a small share of one 56 GB / 16-core
# node). Override per run, e.g. for benchmarks: SPARK_EXECUTORS=16 SPARK_EXECUTOR_CORES=4 dataproc/submit.sh ...
ARGS=(--master "${SPARK_MASTER:-yarn}" --deploy-mode client --conf spark.sql.session.timeZone=UTC
      --conf spark.executorEnv.TZ=UTC --conf spark.yarn.appMasterEnv.TZ=UTC
      --num-executors "${SPARK_EXECUTORS:-4}" --executor-cores "${SPARK_EXECUTOR_CORES:-2}"
      --executor-memory "${SPARK_EXECUTOR_MEMORY:-4g}" --driver-memory "${SPARK_DRIVER_MEMORY:-4g}"
      --conf spark.sql.shuffle.partitions="${SPARK_SHUFFLE_PARTITIONS:-32}")
if [[ -f dataproc/env.tar.gz ]]; then
  ARGS+=(--archives dataproc/env.tar.gz#env --conf spark.pyspark.python=./env/bin/python)
  if [[ -x dataproc/venv/bin/python ]]; then
    ARGS+=(--conf spark.pyspark.driver.python=dataproc/venv/bin/python)
  elif [[ -n "${PY:-}" ]]; then
    ARGS+=(--conf "spark.pyspark.driver.python=$PY")
  fi
elif [[ -n "${PY:-}" ]]; then
  ARGS+=(--conf "spark.pyspark.driver.python=$PY")
fi
exec env TZ=UTC spark-submit "${ARGS[@]}" "$@"
