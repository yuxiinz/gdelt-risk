#!/usr/bin/env bash
# Install (or remove) the cron job that runs the task queue on this Dataproc master:
# every 5 minutes dataproc/task_runner.py connects out to Atlas and runs pending tasks
# (see common/tasks.py; queue tasks from any machine with dataproc/tasks.py).
#
# Once, before installing: put the Atlas connection string in a file only you can read.
#   install -m 600 /dev/null ~/.gdelt-risk.env
#   nano ~/.gdelt-risk.env        # one line:  RISK_MONGO='mongodb+srv://USER:PASSWORD@cluster0.../'
#
#   dataproc/install_task_runner.sh            # install or update the cron line
#   dataproc/install_task_runner.sh --remove   # remove it
# Runner log: ~/gdelt-risk-tasks/runner.log; one log per task next to it.
set -euo pipefail
cd "$(dirname "$0")/.."
REPO=$(pwd)
ENV_FILE=${ENV_FILE:-$HOME/.gdelt-risk.env}
LOG_DIR=${LOG_DIR:-$HOME/gdelt-risk-tasks}
MINUTES=${MINUTES:-5}
MARK="dataproc/task_runner.py"

current=$(crontab -l 2>/dev/null | grep -vF "$MARK" || true)
if [[ ${1:-} == --remove ]]; then
  printf '%s\n' "$current" | sed '/^$/d' | crontab -
  echo "task runner removed from crontab (a task already running finishes on its own)"
  exit 0
fi

[[ -f "$ENV_FILE" ]] || { echo "create $ENV_FILE first (see the top of this script)"; exit 1; }
grep -q '^RISK_MONGO=' "$ENV_FILE" || { echo "$ENV_FILE has no RISK_MONGO=... line"; exit 1; }
chmod 600 "$ENV_FILE"
PY=$(command -v python3)
[[ -x dataproc/venv/bin/python ]] && PY="$REPO/dataproc/venv/bin/python"
"$PY" -c "import pymongo, yaml, pandas" 2>/dev/null || {
  echo "$PY is missing pymongo / yaml / pandas; build dataproc/venv with dataproc/build_env.sh"; exit 1
}
mkdir -p "$LOG_DIR"

# cron has a minimal environment: set PATH, load the env file, run under flock so only one runner exists
line="*/$MINUTES * * * * cd '$REPO' && PATH=/usr/local/bin:/usr/bin:/bin flock -n '$LOG_DIR/runner.lock' bash -c 'set -a; . \"$ENV_FILE\"; set +a; exec \"$PY\" $MARK --log-dir \"$LOG_DIR\"' >> '$LOG_DIR/runner.log' 2>&1"
printf '%s\n%s\n' "$current" "$line" | sed '/^$/d' | crontab -
echo "installed (every $MINUTES minutes):"
crontab -l | grep -F "$MARK"
echo "check that cron runs: systemctl is-active cron;  runner log: $LOG_DIR/runner.log"
