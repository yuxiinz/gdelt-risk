# Running on NYU Dataproc

English · [中文](README.zh.md)

To run the system, follow [Running the system](../README.md#running-the-system) in the main README; this file keeps the cluster details and measurements.

Based on NYU's documentation: [access](https://services.rt.nyu.edu/docs/cloud/dataproc/intro/), [data transfer](https://services.rt.nyu.edu/docs/cloud/dataproc/data_management/), [Spark / YARN](https://services.rt.nyu.edu/docs/cloud/dataproc/computation/).

## The cluster (environment check, 2026-12-03)

| Item | Finding | Impact on this project |
| --- | --- | --- |
| Access | Sign in with an NYU Google account at https://dataproc.hpc.nyu.edu/ssh for a terminal on the master node `nyu-dataproc-m`; the user name is `<NetID>_nyu_edu` | All commands run in this terminal |
| Software | Spark 3.5.3, Python 3.11; pandas 2.1.4, pyarrow 16.1.0, yaml and requests on the driver and all executors; every node runs in UTC | No custom Python environment needed |
| Network | The master node and executors can reach GDELT and GitHub | Code arrives by `git clone`; the cluster downloads the data itself |
| HDFS quota | 500 GB of space and **300,000 files** | Outputs are written as one file per partition |
| Nodes | 4 to 43 (autoscaling), each with 56 GB of memory and 16 vCores | After an idle period the first job waits 3 to 5 minutes for nodes; `Initial job has not accepted any resources` during that time is normal |
| Spark defaults | Cluster deploy mode; 2 executors × 1 core × 2 GB per job | Always submit through `submit.sh`: client mode, 4 × 2 cores × 4 GB by default; override with `SPARK_EXECUTORS`, `SPARK_EXECUTOR_CORES`, `SPARK_EXECUTOR_MEMORY`, `SPARK_SHUFFLE_PARTITIONS` |
| Login from a terminal (tested 2026-12-07) | `gcloud compute ssh nyu-dataproc-m --project=hpc-dataproc-19b8 --zone=us-central1-f` works from a laptop signed in to gcloud with the NYU account; the master has no external address, so gcloud goes through Google's IAP tunnel | The browser terminal is not the only way in |
| Background jobs (tested 2026-12-07) | `crontab` is allowed; a `nohup` process keeps running after the SSH session closes (`KillUserProcesses` is off); the Dataproc jobs API (`gcloud dataproc jobs ...`) is denied to students | Long runs use `nohup`; jobs can be started without logging in through the [task queue](#step-5-task-queue-start-cluster-jobs-without-logging-in) |

## Step 0: get the code

```bash
git clone https://github.com/yuxiinz/gdelt-risk.git ~/gdelt-risk && cd ~/gdelt-risk
```

Update later with `git pull`. A private repository needs a GitHub token or SSH key. Keep the path free of spaces.

Alternative: run `dataproc/package_code.sh` locally to build `dist/gdelt-risk-code.zip`, upload it with "Upload File" in the web terminal, and `unzip -o` it.

## Step 1: environment check

```bash
dataproc/check_env.sh            # -> dataproc/env_report.txt
```

- If executors lack dependencies, run `dataproc/build_env.sh` (venv plus venv-pack); `submit.sh` then ships the environment automatically.
- If executors cannot reach the internet, prefix commands with `SPARK_MASTER='local[*]'` to download on the master node instead.

## Step 2: minimal end-to-end run (about 10 minutes, no data upload)

```bash
dataproc/run_smoke.sh            # -> dataproc/smoke_report.txt
```

1. The cluster downloads two days of GDELT (2023-12-14 and 15) into HDFS;
2. scores them on YARN;
3. scores them again with `local[2]` on the master node;
4. compares the two point by point.

**Result on 2026-12-03: passed.**

| Step | Result | Time |
| --- | --- | --- |
| Download | 768 files; 457k events and 1.248M mentions; nothing missing; 64 MB in HDFS | 231 s |
| Scoring on YARN | 1,720 location matches, 4,608 score points | 237 s |
| Scoring with local[2] on the master node | Same | 200 s |
| Comparison | Identical | — |

With this little data, fixed overheads dominate the run time, so one machine is faster. This is the first data point for the benchmarks.

## Step 3: a meaningful period

```bash
SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_month.sh 2023-11-01 2023-12-31   # -> dataproc/month_report.txt
```

- Downloads two months (about 2 GB) into the canonical layer and writes the scores to `features_<START>_<END>`.
- If `dataproc/expected/<START>_<END>/` exists, the result is compared with it point by point. The repository includes the expected result for 2023-11-01 to 12-31, computed locally with the pandas reference from a fresh download of that period: 136 alerts and 140,544 score points.
- Downloading mostly waits on the network, so a few extra executors for the duration speed it up.
- Re-running a period overwrites only the partitions of the days it covers. `SKIP_INGEST=1` skips the download and re-scores what is already in HDFS.

**Result on 2026-12-03: passed.** Ingest with 8 × 4 cores: 11,712 files per table, 11.89M events and 32.17M mentions, 9 batches missing upstream, 0 failures, 607 s; 0.67 GB events + 1.2 GB mentions in HDFS. Scores match the pandas reference at every point: 36,391 location matches, 140,544 score points, 136 alerts. (The first comparison found 90 Suez events missing from the *reference*: the case-study download box ended at 32°E. The box was widened and the expected result rebuilt; see [findings](../docs/findings_red_sea.md).)

## Full history (once)

The canonical layer does not depend on locations or rules, so the full range is downloaded once, month by month in the background. Only days missing from HDFS are downloaded (checked day by day, events and mentions, both streams), so re-running the same command after an interruption fills exactly the gaps:

```bash
nohup env SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_ingest.sh 2022-01-01 2026-12-03 > ~/ingest.log 2>&1 &
tail -f ~/ingest.log
```

Measured on 2022 with 8 × 4 cores: about 400 s per month (0 failures; a few batches missing upstream). Five years is about 6.5 hours, about 55 GB and 15,000 files. End at yesterday: today's GDELT is not complete yet. Scoring and publishing the full history waits until the locations and rules are final, since both change the scores.

**Result on 2026-12-04: complete.** 2022-01-01 to 2026-12-03 is in HDFS: 17.2 GB of events and 28.7 GB of mentions, 15.7k files. 1,781 of the 1,798 days have data. **GDELT itself has no files from about 2025-06-14 17:00 to 2025-07-02 02:30 UTC** (every 15-minute file returns 404 upstream). Those days are recorded as missing and not retried, and the evaluation leaves out the outage plus the 28 days of baseline recovery after it (`exclude_periods` in `common/rules.yaml`).

## Backtest (after the full history and the gazetteer)

```bash
nohup env SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_backtest.sh 2022-01-01 2026-12-02 > ~/backtest.log 2>&1 &
```

For all platform locations, the script:
1. fetches PortWatch labels and GDACS hazards;
2. scores the canonical layer twice, with both GDELT streams and with English only;
3. runs `batch/evaluate_spark.py` on each.

The results go to `dataproc/backtest/<streams>/` (`metrics.csv`, `alerts.csv`, `disruptions.csv`), small enough to commit for the report.

## Step 4: publish to MongoDB Atlas for the live machine

The live layer runs on a PC, which the cluster cannot reach; the two meet in MongoDB Atlas ([docs/design.md](../docs/design.md), section 6).

```bash
python3 -m pip install --user pymongo dnspython          # once
export RISK_MONGO='mongodb+srv://USER:PASSWORD@cluster0.n27g0fr.mongodb.net/'
dataproc/run_publish.sh 2026-10-01 2026-12-02             # -> dataproc/publish_report.txt
```

0. fetches PortWatch daily traffic from 10 weeks before the start to today and labels disruptions (the labels feed the evaluation, the traffic goes to the dashboard);
1. downloads the period into the canonical layer (`SKIP_INGEST=1` reuses what is there);
2. scores it with `live/config_live.yaml` (English only, four stored series);
3. `bootstrap_live.py --target snapshot` writes the live state as of the end date, the score history, the alerts and the PortWatch traffic to Atlas.

All writes run on the driver, i.e. on the master node. Atlas' Network Access list only needs the master's address, which the report prints. Then start the [Atlas mode on the PC](../live/README.md#start-from-a-cluster-snapshot-atlas).

Choose an end date close to today: the PC replays from there to now from the GDELT archive.

**Result on 2026-12-04: passed.** `run_publish.sh 2026-10-01 2026-12-02` took about 16 minutes: download 524 s (12,096 files, none missing), scoring 231 s, publishing 193 s. It published 504 score day documents, 25 alerts and a snapshot of 7,448 operations (0.2 MB). The PC loaded the snapshot, caught up and ran 1 minute behind GDELT.

## Step 5: task queue (start cluster jobs without logging in)

The master has no public address, so nothing can connect in to start a job. Instead a cron job on the master connects out to Atlas every 5 minutes, takes the oldest queued task and runs the matching script. Anyone with the Atlas connection string queues tasks from their own machine (`common/tasks.py`).

Set up once, on the master, by the person whose cluster account will run the jobs:

```bash
python3 -m pip install --user pymongo dnspython     # once, if not done for Step 4
install -m 600 /dev/null ~/.gdelt-risk.env
nano ~/.gdelt-risk.env            # one line: RISK_MONGO='mongodb+srv://USER:PASSWORD@cluster0.n27g0fr.mongodb.net/'
dataproc/install_task_runner.sh   # adds the cron line (every 5 minutes); --remove takes it out
systemctl is-active cron          # should print: active
```

This is the only place the connection string is saved on the cluster. The file is readable only by you; give the runner its own Atlas database user so it can be revoked on its own. The runner runs the code as checked out on the master: `git pull` there to update it.

Then, from any machine (after `source .env`):

```bash
.venv/bin/python dataproc/cluster_tasks.py submit check          # harmless first test
.venv/bin/python dataproc/cluster_tasks.py submit portwatch      # new PortWatch days for the dashboard
.venv/bin/python dataproc/cluster_tasks.py submit publish 2022-01-01 2026-12-06 --set SKIP_INGEST=1
.venv/bin/python dataproc/cluster_tasks.py list                  # recent tasks and when the runner last polled
.venv/bin/python dataproc/cluster_tasks.py show <id>             # status and the end of the log
.venv/bin/python dataproc/cluster_tasks.py cancel <id>           # a pending task, or stop a running one
```

| Type | Dates | Settings (`--set`) | Runs |
| --- | --- | --- | --- |
| `check` | — | — | `check_env.sh` |
| `portwatch` | — | — | `refresh_portwatch.py`: PortWatch traffic up to today for the published config; scores and the snapshot are untouched |
| `ingest` | START END | `SPARK_EXECUTORS` (1–16), `SPARK_EXECUTOR_CORES` (1–8) | `run_ingest.sh` |
| `publish` | START END | the above, `SKIP_INGEST=1`, `PUBLISH_SINCE=YYYY-MM-DD` | `run_publish.sh` |
| `backtest` | START END | `SPARK_EXECUTORS`, `SPARK_EXECUTOR_CORES` | `run_backtest.sh` |
| `benchmark` | — | `SIZES` (`1`, `10`, `100`), `PHASES` (`subtask`, `scoring`) | `run_benchmark.sh` |

- Only these types exist. Dates and settings must match fixed patterns, checked when a task is queued and again on the cluster, and the script is started without a shell. A task document changed in Atlas to anything else is marked failed ("rejected"), never run.
- **Daily ingest, automatic**: every day after 01:00 UTC the runner queues itself `ingest` of the last 7 days (`daily-ingest-<day>` in `list`). Only days missing from HDFS are downloaded, so it usually takes a few minutes and also fills days missed while the runner was down. The PC keeps no raw data; this is the archive. `task_runner.py --no-schedule` turns it off.
- One task runs at a time (`flock`). It sends a heartbeat every minute; a running task without a heartbeat for 15 minutes (for example after a reboot of the master) is marked failed at the next poll. A task is stopped after 12 hours.
- Logs: `~/gdelt-risk-tasks/runner.log`, plus one file per task next to it; the last 60 lines are also stored with the task (`show`).
- If `list` says the runner has not polled for over 15 minutes, cron stopped or Atlas refuses the master's outbound address because it changed. `runner.log` says which; add the new address (`curl -s https://api.ipify.org`) to Atlas Network Access.
- The dashboard API shows the queue read-only at `/api/tasks`. Queuing goes only through `cluster_tasks.py`, since the dashboard has no login.

**Result on 2026-12-08: passed.** Queued from a laptop, run on the master: `check` (3 minutes) and `portwatch` (1 minute) by a manual runner, then, once cron was installed, the runner queued and ran `daily-ingest-2026-12-07` by itself (3 minutes), adding the missing days up to 2026-12-07 to HDFS.

## Capacity

- About 30 MB per day (events 14 MB + mentions 16 MB), or about 11 GB per year.
- 2019 to the present is about 87 GB, or about 260 GB with 3 replicas, inside the 500 GB space quota.
- One file per (stream, day) gives about 23,000 files for 8 years, well under the 300,000-file limit.

## Files

| File | Purpose |
| --- | --- |
| `submit.sh` | spark-submit wrapper: YARN client mode, UTC, resource settings; ships `env.tar.gz` if present |
| `check_env.sh`, `env_probe.py` | Step 1 |
| `run_smoke.sh`, `compare_outputs.py` | Step 2; `compare_outputs.py` compares against the pandas reference (`--pandas-out`) or another Spark output (`--spark-ref`) |
| `run_month.sh`, `expected/` | Step 3 |
| `run_ingest.sh` | Full history, month by month |
| `run_benchmark.sh` | Benchmarks: scaling and engine comparison ([benchmark/README.md](../benchmark/README.md)) |
| `run_backtest.sh` | Backtest of all locations, both stream settings |
| `run_publish.sh` | Step 4 |
| `install_task_runner.sh`, `task_runner.py`, `cluster_tasks.py`, `refresh_portwatch.py` | Step 5: cron setup, the runner on the master, the command line to queue tasks, the PortWatch-only refresh |
| `diagnose_diff.py` | When a comparison fails: which events and score points differ, by location, variant and day |
| `run_slice.sh` | Optional: upload the local case-study data and compare with the pandas reference |
| `build_env.sh`, `requirements-cluster.txt`, `package_code.sh` | Fallbacks: package a Python environment, package the code |

The speed layer (Kafka, Redis, MongoDB, scorer, dashboard) does not run on the cluster; see [docs/design.md](../docs/design.md), section 6.
