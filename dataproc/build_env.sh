#!/usr/bin/env bash
# Only if check_env.sh shows pandas / pyarrow / yaml / requests MISSING (or too old) on the
# executors. Builds a venv on the cluster login node (same OS and CPU as the workers) and packs
# it with venv-pack; dataproc/submit.sh then ships it with every job.
set -euo pipefail
cd "$(dirname "$0")/.."
PYTHON=${PYTHON:-python3}
$PYTHON -m venv dataproc/venv
dataproc/venv/bin/pip install --upgrade pip
dataproc/venv/bin/pip install -r dataproc/requirements-cluster.txt venv-pack
rm -f dataproc/env.tar.gz
dataproc/venv/bin/venv-pack -p dataproc/venv -o dataproc/env.tar.gz
ls -lh dataproc/env.tar.gz
echo "dataproc/submit.sh will now ship this environment."
