#!/usr/bin/env bash
# Benchmarks on NYU Dataproc (needs the canonical layer: dataproc/run_ingest.sh). Two parts:
#
#   subtask   "event filter + location match + daily count" (benchmark/subtask.py) in four ways,
#             outputs checked to agree: Spark on one machine (local[16] on the master), Spark on YARN,
#             Dask on one machine (16 processes, reading a local copy), Hadoop Streaming MapReduce
#   scoring   the full scoring job (batch/score_spark.py): one machine against YARN, and YARN with
#             2, 4, 8 and 16 executors on the 10% size (strong scaling)
#
# Sizes are time spans (benchmark/subtask.py): 1 = 18 days, 10 = 6 months, 100 = about 5 years.
#   nohup env SIZES="1 10" dataproc/run_benchmark.sh > ~/benchmark.log 2>&1 &
#   nohup env SIZES="100" PHASES="subtask scoring" dataproc/run_benchmark.sh > ~/benchmark100.log 2>&1 &
# Every timing is appended to dataproc/benchmark/results.csv (small: commit it for the report).
# Dask: python3 -m pip install --user "dask[dataframe]==2024.8.0"  (skipped if missing)
set -euo pipefail
cd "$(dirname "$0")/.."
SIZES=${SIZES:-"1 10"}
PHASES=${PHASES:-"subtask scoring"}
SCALING_EXECUTORS=${SCALING_EXECUTORS:-"2 4 8 16"}
LOCAL_SIZES=${LOCAL_SIZES:-"1 10"}            # one-machine runs: 100% would take hours on one node
HDFS_BASE=${HDFS_BASE:-/user/$USER/gdelt-risk}
BENCH=$HDFS_BASE/bench
PY=${PY:-python3}
OUT=dataproc/benchmark
WORK=${WORK:-/tmp/$USER-bench}
EVENTS=hdfs://$HDFS_BASE/canonical/gdelt_events
mkdir -p $OUT $WORK
RESULTS=$OUT/results.csv
[[ -f $RESULTS ]] || echo "utc,phase,engine,mode,size,executors,cores,wall_seconds,job_seconds,rows" > $RESULTS

record() {   # phase engine mode size executors cores wall job rows
  echo "$(date -u +%Y-%m-%dT%H:%M:%S),$*" | tr ' ' ',' >> $RESULTS
  echo "   -> $2 $3 size $4: wall $7 s, job ${8:-?} s, rows ${9:-?}"
}
result_field() { grep -o "$1=[0-9.]*" | tail -1 | cut -d= -f2; }

$PY - "$WORK" <<'PY'
import sys
sys.path.insert(0, ".")
from common.config import load_config, dump_config
from benchmark.subtask import dump_spec, spec_from_config
config = load_config("live/config_live.yaml")
dump_config(config, f"{sys.argv[1]}/config.yaml")
dump_spec(spec_from_config(config), f"{sys.argv[1]}/spec.json")
PY

for SIZE in $SIZES; do
  read -r START END < <($PY -c "import sys; sys.path.insert(0,'.'); from benchmark.subtask import SIZES; print(*SIZES['$SIZE'])")
  echo "== $(date -u)  size $SIZE%: $START .. $END"

  if [[ " $PHASES " == *" subtask "* ]]; then
    OUTS=()
    if [[ " $LOCAL_SIZES " == *" $SIZE "* ]]; then
      echo "-- subtask: Spark, one machine (local[16])"
      t=$(date +%s)
      log=$(SPARK_MASTER='local[16]' SPARK_DRIVER_MEMORY=24g dataproc/submit.sh benchmark/subtask_spark.py \
            --config $WORK/config.yaml --events $EVENTS --size $SIZE --out hdfs://$BENCH/spark_local_$SIZE 2>&1 | grep RESULT || true)
      record subtask spark local $SIZE 1 16 $(( $(date +%s) - t )) "$(echo "$log" | result_field seconds)" "$(echo "$log" | result_field rows)"
    fi
    echo "-- subtask: Spark, YARN 8 x 4"
    t=$(date +%s)
    log=$(SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/submit.sh benchmark/subtask_spark.py \
          --config $WORK/config.yaml --events $EVENTS --size $SIZE --out hdfs://$BENCH/spark_yarn_$SIZE 2>&1 | grep RESULT || true)
    record subtask spark yarn $SIZE 8 4 $(( $(date +%s) - t )) "$(echo "$log" | result_field seconds)" "$(echo "$log" | result_field rows)"
    rm -rf $WORK/spark_$SIZE && hdfs dfs -get hdfs://$BENCH/spark_yarn_$SIZE $WORK/spark_$SIZE
    OUTS+=("spark=$WORK/spark_$SIZE")

    if [[ " $LOCAL_SIZES " == *" $SIZE "* ]] && $PY -c "import dask.dataframe" 2>/dev/null; then
      echo "-- subtask: Dask, one machine (16 processes), after copying the events to local disk"
      rm -rf $WORK/events_$SIZE && mkdir -p $WORK/events_$SIZE
      t=$(date +%s)
      for STREAM in english translated; do
        mkdir -p $WORK/events_$SIZE/stream=$STREAM
        paths=$($PY -c "
import pandas as pd
print(' '.join(f'$HDFS_BASE/canonical/gdelt_events/stream=$STREAM/dt={d:%Y-%m-%d}' for d in pd.date_range('$START', '$END')))")
        hdfs dfs -get $paths $WORK/events_$SIZE/stream=$STREAM/ 2>/dev/null || true
      done
      record subtask dask copy_to_local $SIZE 1 16 $(( $(date +%s) - t )) "" "$(du -sm $WORK/events_$SIZE | cut -f1)MB"
      t=$(date +%s)
      log=$($PY benchmark/subtask_dask.py --config $WORK/config.yaml --events $WORK/events_$SIZE --size $SIZE \
            --out $WORK/dask_$SIZE.csv --workers 16 2>&1 | grep RESULT || true)
      record subtask dask local $SIZE 1 16 $(( $(date +%s) - t )) "$(echo "$log" | result_field seconds)" "$(echo "$log" | result_field rows)"
      OUTS+=("dask=$WORK/dask_$SIZE.csv")
      rm -rf $WORK/events_$SIZE
    else
      echo "-- subtask: Dask skipped (not installed, or size not in LOCAL_SIZES)"
    fi

    JAR=$(ls /usr/lib/hadoop-mapreduce/hadoop-streaming*.jar 2>/dev/null | head -1 || true)
    if [[ -n "$JAR" ]]; then
      echo "-- subtask: Hadoop Streaming MapReduce (input: tab-separated text extracted by Spark)"
      t=$(date +%s)
      SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/submit.sh benchmark/extract_tsv.py --events $EVENTS \
        --size $SIZE --out hdfs://$BENCH/tsv_$SIZE --files $([[ $SIZE == 100 ]] && echo 256 || echo 32) > /dev/null 2>&1
      record subtask mapreduce extract_text $SIZE 8 4 $(( $(date +%s) - t )) "" ""
      hdfs dfs -rm -r -f -skipTrash $BENCH/mr_$SIZE > /dev/null 2>&1 || true
      t=$(date +%s)
      hadoop jar "$JAR" -D mapreduce.job.name="gdelt-risk-bench-mr-$SIZE" -D mapreduce.job.reduces=8 \
        -files benchmark/mr_mapper.py,benchmark/mr_reducer.py,benchmark/subtask.py,$WORK/spec.json \
        -input hdfs://$BENCH/tsv_$SIZE -output hdfs://$BENCH/mr_$SIZE \
        -mapper "python3 mr_mapper.py spec.json" -reducer "python3 mr_reducer.py" > $WORK/mr_$SIZE.log 2>&1 || true
      wall=$(( $(date +%s) - t ))
      rm -f $WORK/mr_$SIZE.tsv && hdfs dfs -getmerge $BENCH/mr_$SIZE $WORK/mr_$SIZE.tsv 2>/dev/null || true
      record subtask mapreduce yarn $SIZE - - $wall "" "$(wc -l < $WORK/mr_$SIZE.tsv 2>/dev/null || echo 0)"
      OUTS+=("mapreduce=$WORK/mr_$SIZE.tsv")
      hdfs dfs -rm -r -f -skipTrash $BENCH/tsv_$SIZE > /dev/null 2>&1 || true
    else
      echo "-- subtask: MapReduce skipped (no hadoop-streaming jar found)"
    fi
    echo "-- subtask outputs agree?"
    $PY benchmark/compare_subtask.py "${OUTS[@]}" || true
  fi

  if [[ " $PHASES " == *" scoring "* ]]; then
    $PY -c "
import sys; sys.path.insert(0, '.'); from common.config import load_config, dump_config
c = load_config('$WORK/config.yaml'); c['period'].update(start='$START', end='$END'); dump_config(c, '$WORK/score_$SIZE.yaml')"
    score() {   # mode executors cores
      local t=$(date +%s)
      local master=yarn; [[ $1 == local ]] && master='local[16]'
      SPARK_MASTER=$master SPARK_DRIVER_MEMORY=$([[ $1 == local ]] && echo 24g || echo 4g) \
        SPARK_EXECUTORS=$2 SPARK_EXECUTOR_CORES=$3 SPARK_SHUFFLE_PARTITIONS=$(( $2 * $3 * 2 )) \
        dataproc/submit.sh batch/score_spark.py --config $WORK/score_$SIZE.yaml --events $EVENTS \
        --mentions hdfs://$HDFS_BASE/canonical/gdelt_mentions --counts hdfs://$HDFS_BASE/counts/gdelt_events \
        --disruptions slice_red_sea/data/disruptions.csv --out hdfs://$BENCH/score_${1}_${2}x${3}_$SIZE > $WORK/score.log 2>&1 \
        || echo "   (failed, see $WORK/score.log)"
      record scoring spark $1 $SIZE $2 $3 $(( $(date +%s) - t )) "" ""
    }
    if [[ " $LOCAL_SIZES " == *" $SIZE "* ]]; then echo "-- scoring: one machine (local[16])"; score local 1 16; fi
    if [[ $SIZE == 10 ]]; then
      for N in $SCALING_EXECUTORS; do echo "-- scoring: YARN $N x 4"; score yarn $N 4; done
    else
      echo "-- scoring: YARN 8 x 4"; score yarn 8 4
    fi
  fi
done
echo "== done $(date -u); results in $RESULTS"
