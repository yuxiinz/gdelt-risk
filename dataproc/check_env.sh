#!/usr/bin/env bash
# Step 1 on the cluster: what does it provide? Writes dataproc/env_report.txt (send it back).
set -uo pipefail
cd "$(dirname "$0")/.."
OUT=dataproc/env_report.txt
{
  echo "== date";            date -u
  echo "== host";            hostname
  echo "== python3";         python3 --version 2>&1; which python3
  python3 -c "import pandas, pyarrow, yaml; print('login python3: pandas', pandas.__version__, 'pyarrow', pyarrow.__version__, 'yaml', yaml.__version__)" 2>&1 | tail -1
  echo "== conda";           conda --version 2>&1 | head -1
  echo "== spark-submit";    spark-submit --version 2>&1 | grep -iE "version [0-9]" | head -3
  echo "== java";            java -version 2>&1 | head -1
  echo "== hdfs home";       hdfs dfs -ls /user/$USER 2>&1 | head -5
  echo "== hdfs quota (QUOTA REM_QUOTA SPACE_QUOTA REM_SPACE_QUOTA DIRS FILES BYTES PATH)"
  hdfs dfs -count -q -h /user/$USER 2>&1
  echo "== hdfs free";       hdfs dfs -df -h / 2>&1
  echo "== login-node internet to GDELT"
  curl -s -m 10 https://data.gdeltproject.org/gdeltv2/lastupdate.txt | head -1 || echo "FAILED"
  echo "== yarn queues";     yarn queue -status default 2>&1 | head -8
  echo "== yarn nodes (memory / vcores per node; the cluster autoscales 3-43 nodes)"
  yarn node -list -showDetails 2>&1 | grep -E "Node-Id|Total Nodes|Configured Resources|memory" | head -12
  echo "== spark defaults";  grep -E "executor|driver|dynamicAllocation|pyspark|deployMode" /etc/spark/conf/spark-defaults.conf 2>&1 | head -20
  echo "== home dir usage";  du -sh ~ 2>&1; df -h ~ 2>&1 | tail -1
  echo "== env probe (driver + executors)"
  dataproc/submit.sh dataproc/env_probe.py 2>&1 | sed -n '/=== ENV PROBE REPORT ===/,$p'
} > "$OUT" 2>&1
cat "$OUT"
echo; echo "Saved to $OUT"
