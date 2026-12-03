#!/usr/bin/env bash
# Step 2 on the cluster: run the Red Sea slice on YARN and check it equals the pandas reference.
# Needs the slice data in slice_red_sea/data (copy it, or run slice_red_sea/fetch_filter.py here).
# Writes dataproc/slice_report.txt (send it back).
set -euo pipefail
cd "$(dirname "$0")/.."
HDFS_BASE=${HDFS_BASE:-/user/$USER/gdelt-risk}
PY=${PY:-$([[ -x dataproc/venv/bin/python ]] && echo dataproc/venv/bin/python || echo python3)}
OUT=dataproc/slice_report.txt
D=slice_red_sea/data
{
  echo "== upload slice inputs to HDFS ($HDFS_BASE/slice)"
  hdfs dfs -mkdir -p "$HDFS_BASE/slice"
  hdfs dfs -put -f $D/candidates $D/counts "$HDFS_BASE/slice/"
  hdfs dfs -du -s -h "$HDFS_BASE/slice"

  echo "== Spark on YARN"
  start=$(date +%s)
  dataproc/submit.sh batch/score_spark.py --config slice_red_sea/config.yaml \
    --events "hdfs://$HDFS_BASE/slice/candidates/events" --mentions "hdfs://$HDFS_BASE/slice/candidates/mentions" \
    --counts "hdfs://$HDFS_BASE/slice/counts/events" --disruptions $D/disruptions.csv \
    --out "hdfs://$HDFS_BASE/slice_out" 2>&1 | grep -vE "^\s*$|WARN|INFO" | tail -30
  echo "spark job seconds: $(( $(date +%s) - start ))"

  echo "== copy output back and run the pandas reference on this node"
  rm -rf dataproc/slice_out dataproc/pandas_out
  hdfs dfs -get "$HDFS_BASE/slice_out" dataproc/slice_out
  start=$(date +%s)
  $PY slice_red_sea/score.py --out dataproc/pandas_out > /dev/null
  echo "pandas seconds: $(( $(date +%s) - start ))"

  echo "== compare"
  $PY dataproc/compare_outputs.py --spark-out dataproc/slice_out --pandas-out dataproc/pandas_out
} 2>&1 | tee "$OUT"
echo; echo "Saved to $OUT"
