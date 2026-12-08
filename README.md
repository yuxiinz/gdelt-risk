# Global Supply Chain Risk Early-Warning Platform

English · [中文](README.zh.md)

The platform turns the GDELT global news stream into an **early-warning risk score** for ports and maritime chokepoints, and tests against IMF PortWatch traffic whether the score rises before traffic falls. The score is anomaly detection, not a forecast: it measures how unusual local news is compared with each location's own history.

- Original proposal and first architecture draft: [docs/background/](docs/background/)
- Architecture, rules and key decisions as built: [docs/design.md](docs/design.md)
- Results of the Red Sea case study: [docs/findings_red_sea.md](docs/findings_red_sea.md)

## Running the system

Everything needed to run the platform is in this section, in order. The system has two halves that meet in MongoDB Atlas:

- **Cluster (NYU Dataproc)**: downloads GDELT history, scores it with Spark and publishes the score history, alerts, PortWatch traffic and a snapshot of the live state to Atlas.
- **Your PC**: loads that snapshot and follows the live 15-minute GDELT feed (producer → Kafka → Spark Streaming → Redis / Atlas); the dashboard reads Redis and Atlas.

![Data flow from the data sources to the dashboard](docs/diagrams/data_flow.svg)

The cluster covers the history up to the last publish; the PC continues from there, so Atlas holds one continuous series. Raw GDELT data never goes to Atlas and the PC keeps no copy of it: the full archive is in HDFS on the cluster, kept current by a daily ingest (Step 3, item 4).

| You want to | Do |
| --- | --- |
| Run the whole system as deployed | Steps 1 to 6 |
| Only see or work on the dashboard, on the data already in Atlas | Steps 1 and 2, then [Dashboard only](#dashboard-only) |
| Run the whole pipeline on one machine, without the cluster or Atlas | Step 1, then [Everything on one machine](#everything-on-one-machine) |
| Show the Red Sea case replayed as a live stream | Step 1, then [Replay demo](#replay-demo) |

### Step 1. Your PC: tools and code

Install Python 3.11 ([uv](https://docs.astral.sh/uv/) recommended), Docker Desktop and Java 17 (Spark needs it; on a Mac `brew install openjdk@17`, then check with `java -version`). Then:

```bash
git clone https://github.com/yuxiinz/gdelt-risk.git && cd gdelt-risk
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -r requirements.txt
```

### Step 2. MongoDB Atlas: your own account (once per person)

The project uses one free M0 cluster in Atlas. Accept the project invitation (or create an M0 cluster if you start from scratch), then in Atlas:

1. **Database Access** → Add New Database User: password authentication, role "Read and write to any database". Each person creates their own user.
2. **Network Access** → Add IP Address → Add Current IP Address. Do this again when your network changes.
3. **Connect** → Drivers: copy the connection string `mongodb+srv://<user>:<password>@<cluster host>/` and fill in your user and password.

Save it in `.env` in the repository root (git-ignored). Never commit it or post it in a chat.

```bash
echo "export RISK_MONGO='mongodb+srv://<user>:<password>@<cluster host>/'" > .env && chmod 600 .env
source .env && .venv/bin/python serving/check_mongo.py        # connects, reads and writes a test database
```

### Step 3. Cluster: publish history to Atlas

One person does this; everyone then shares the result through Atlas. **Skip this step if the data is already in Atlas** (Step 5 shows it).

1. Open a terminal on the master node: sign in with your NYU Google account at https://dataproc.hpc.nyu.edu/ssh (user `<NetID>_nyu_edu`), or from your own terminal with gcloud signed in to the NYU account: `gcloud compute ssh nyu-dataproc-m --project=hpc-dataproc-19b8 --zone=us-central1-f`. Get the code:
   ```bash
   git clone https://github.com/yuxiinz/gdelt-risk.git ~/gdelt-risk && cd ~/gdelt-risk
   ```
   Later updates: `git pull`. A first-time check of the cluster (optional): `dataproc/check_env.sh`, then `dataproc/run_smoke.sh` (a 2-day end-to-end run, about 10 minutes).
2. Publish a period to Atlas. `START` must be at least 28 days before `END` (the baseline warm-up), and `END` must be yesterday or earlier (UTC): today's GDELT is not complete yet. Days not yet in HDFS are downloaded first.
   ```bash
   python3 -m pip install --user pymongo dnspython                 # once
   export RISK_MONGO='mongodb+srv://<user>:<password>@<cluster host>/'   # type it; do not save it on the shared cluster (except for step 4 below)
   dataproc/run_publish.sh 2026-10-01 2026-12-02                   # about 16 minutes for two months
   ```
   All writes to Atlas come from the master node. If the publish cannot reach Atlas, add the address the report prints ("this node's address for Atlas Network Access") to Network Access and run it again. The report is in `dataproc/publish_report.txt`.
3. Optional, for the backtest and benchmarks: the full history (about 6.5 hours, 55 GB; re-running the same command fills any gaps), then the backtest:
   ```bash
   nohup env SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_ingest.sh 2022-01-01 2026-12-03 > ~/ingest.log 2>&1 &
   nohup env SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_backtest.sh 2022-01-01 2026-12-02 > ~/backtest.log 2>&1 &
   ```
4. Optional: start cluster jobs without logging in. After a one-time setup on the master (a cron job that polls Atlas; [dataproc/README.md, Step 5](dataproc/README.md#step-5-task-queue-start-cluster-jobs-without-logging-in)), the cluster ingests the past day of GDELT into HDFS every morning by itself, and anyone queues a publish, backtest, benchmark or PortWatch refresh from their own machine:
   ```bash
   source .env && .venv/bin/python dataproc/cluster_tasks.py submit portwatch
   .venv/bin/python dataproc/cluster_tasks.py list
   ```

### Step 4. Your PC: start the live layer

```bash
source .env
docker compose up -d              # Kafka, Redis and a local MongoDB, on localhost only
./live/run_live.sh atlas
```

`atlas` loads the latest snapshot from Atlas into Redis, writes the cluster's config to `live/run/config.yaml`, then starts the producer, the Spark Streaming scorer and a watchdog. (`RISK_ARCHIVE=1` also starts `live/archiver.py`, a second Kafka consumer that keeps a local Parquet copy of every batch; off by default, since HDFS holds the archive.) The producer first catches up from the snapshot's end to now (about 96 batches per day, a few minutes), then publishes each new GDELT batch. Logs are in `live/run/*.log`.

**Only one live layer may write to the same Atlas database at a time.** Two machines would each decide which late GDELT files are missing and overwrite each other's scores. To try Step 4 on another machine, stop the running one first (`./live/run_live.sh stop`).

### Step 5. Dashboard

```bash
source .env
RISK_CONFIG=live/run/config.yaml .venv/bin/python -m uvicorn serving.api:app --port 8000
```

Open http://localhost:8000. The status bar shows the latest scored batch; "Stale" means the scorer has stopped (Step 6).

### Step 6. Day to day

```bash
./live/run_live.sh stop                                           # stop the live layer
source .env && docker compose up -d && ./live/run_live.sh resume  # after a stop, a reboot or docker compose down
```

- `resume` keeps the live state in Redis and continues after the last scored batch; the cluster is not needed.
- If the scorer stops (for example after a network outage), the watchdog restarts the live layer. After 5 quick restarts it gives up and writes "giving up" to `live/run/watchdog.log`; then run the two commands above.
- Use `./live/run_live.sh atlas` again only after a new publish from the cluster (Step 3), or if the Redis state is gone (`docker compose down -v`).
- The dashboard's PortWatch traffic changes only when the cluster writes it. PortWatch adds new days about once a week; refresh them with `dataproc/cluster_tasks.py submit portwatch` (Step 3, item 4).

### Dashboard only

For frontend work on the data already in Atlas: Steps 1 and 2, then edit under `dashboard/`, run `npm install && npm run build` (writes into `serving/static/`), then:

```bash
source .env
RISK_CONFIG=live/config_live.yaml .venv/bin/python -m uvicorn serving.api:app --reload --port 8000
```

No Docker, Kafka or Java needed. The SPA lives in `dashboard/` (Vite + React + AmCharts); `npm run build` replaces `serving/static/` so uvicorn can serve it without Node. For hot reload while coding, run `npm run dev` in `dashboard/` (proxies `/api` to `:8000`) with the API up. Without Redis the ranking falls back to the latest point in Atlas and live alert notifications do not arrive.

### Everything on one machine

The same pipeline without the cluster or Atlas: Spark scores about a month of history locally (`period` in `live/config_live.yaml`), takes the snapshot, then the live layer follows the real GDELT feed, writing to the local MongoDB. Needs Step 1 and about 16 GB of memory.

```bash
docker compose up -d
export RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data
.venv/bin/python slice_red_sea/fetch_filter.py events      # backfill the period's GDELT events (about 1 GB per month)
.venv/bin/python slice_red_sea/fetch_filter.py mentions
.venv/bin/python common/portwatch.py                       # PortWatch traffic and disruption labels
unset RISK_CONFIG RISK_DATA
./live/run_live.sh local                                    # batch -> snapshot -> scorer + producer
env -u RISK_MONGO RISK_CONFIG=live/config_live.yaml RISK_TRAFFIC=live/data/portwatch_daily.parquet \
  .venv/bin/python -m uvicorn serving.api:app --port 8000   # http://localhost:8000
./live/run_live.sh stop
```

- `local` first resets this machine's live state (Redis, the `live/run` directory, the Kafka topic). Do not run it on the machine that runs Step 4.
- Keep `env -u RISK_MONGO` when starting the dashboard: otherwise the API reads Atlas instead of the local MongoDB.
- Another period: edit `period` in `live/config_live.yaml`. `start` must be at least 28 days before `end`, and `end` must be before today (UTC). The first 28 days are the baseline warm-up, so z scores and alerts start after them.

### Replay demo

The Red Sea case study replayed as a live stream on the local MongoDB: Spark scores history up to 2023-12-10, then the producer replays from 2023-12-11 at 0.5 s per 15-minute batch. Needs Step 1.

```bash
.venv/bin/python slice_red_sea/fetch_filter.py events      # case-study data, once: about 15 minutes; streams about 10 GB, stores about 500 MB
.venv/bin/python slice_red_sea/fetch_filter.py mentions
.venv/bin/python slice_red_sea/portwatch_labels.py
docker compose up -d
./serving/run_demo.sh
env -u RISK_MONGO RISK_REDIS_PREFIX=demo: RISK_MONGO_DB=gdelt_risk_demo .venv/bin/python -m uvicorn serving.api:app --port 8000
./serving/run_demo.sh stop
```

When the replay reaches 2023-12-15 18:45 UTC, Bab el-Mandeb raises a live alert. Its evidence includes reports of a cargo ship in the Red Sea hit by a projectile launched from Yemen. The alert comes about 3.5 days before PortWatch traffic starts to fall.

### Tests

```bash
.venv/bin/python -m pytest tests/test_spark_matches_pandas.py tests/test_streams.py \
  tests/test_config.py tests/test_producer_wait.py -q                  # no services needed, about 4 min
docker compose up -d
.venv/bin/python -m pytest tests/ -q                                    # adds live vs batch, warm start, score store: about 45 min
RUN_NETWORK_TESTS=1 .venv/bin/python -m pytest tests/test_ingest.py -q  # downloads one real day, about 40 s
```

The tests always use the local MongoDB, even when `RISK_MONGO` points at Atlas.

### Case-study results (offline)

The Red Sea results in [docs/findings_red_sea.md](docs/findings_red_sea.md), from the case-study data downloaded in [Replay demo](#replay-demo):

```bash
.venv/bin/python slice_red_sea/score.py          # pandas reference -> slice_red_sea/data/results/
.venv/bin/python slice_red_sea/plot.py           # -> slice_red_sea/figures/
.venv/bin/python batch/score_spark.py --config slice_red_sea/config.yaml \
  --events slice_red_sea/data/candidates/events --mentions slice_red_sea/data/candidates/mentions \
  --counts slice_red_sea/data/counts/events --disruptions slice_red_sea/data/disruptions.csv \
  --out slice_red_sea/data/spark
```

Component details (not needed to run the system): [dataproc/](dataproc/README.md) (cluster measurements, month runs, benchmarks), [live/](live/README.md) (producer), [stream/](stream/README.md) (scorer state), [serving/](serving/README.md) (API endpoints).

## Status (2026-12-04)

**The minimal end-to-end system runs on real data.** The NYU Dataproc cluster downloads and scores GDELT, then publishes the score history and a snapshot of the live state to MongoDB Atlas. A PC loads that snapshot and continues on the live 15-minute GDELT feed, about one minute behind GDELT. The run so far covered two locations, the Bab el-Mandeb Strait and the Suez Canal; the platform's 10 locations are now configured, with the gazetteer for the 8 new ones still to build. Every layer is covered by point-by-point consistency tests.

![System Architecture & Three-Tier Lambda Deployment](docs/diagrams/architecture.svg)

*UML diagrams (Class, Sequence, Scoring Activity, State Machines) and PlantUML sources: [docs/diagrams/](docs/diagrams/README.md) · [docs/design.md](docs/design.md).*

Each store has one job: HDFS keeps the full raw data that Spark recomputes from, Redis keeps the scorer's millisecond-level working state, and Atlas keeps the results that the dashboard and the hand-off need. Details are in [docs/design.md](docs/design.md).

### Done

| Component | Status | Evidence |
| --- | --- | --- |
| Red Sea case study | ✅ | Aug 2023 to Mar 2024. With a 50 km radius the score alerted 21.6 days before traffic fell, with no false alarms in the quiet period. Matching news to locations needs a FeatureID gazetteer, not just a radius ([findings](docs/findings_red_sea.md)) |
| Scoring rules v2 | ✅ | Every rule uses only data available at time t, which is what lets the live and batch results agree |
| Spark batch job `batch/score_spark.py` | ✅ | Matches the pandas reference implementation at every point (562k score points) |
| Distributed GDELT ingest `batch/ingest_spark.py` | ✅ | One file per partition (the NYU quota counts files) |
| NYU Dataproc: environment check, 2-day run, two months of real data | ✅ | 2023-11 to 12: 23,424 files and 44M rows downloaded in 607 s on 8 × 4 cores; every score point and alert matches the local reference |
| Live path: producer → Kafka → Spark Streaming → Redis / MongoDB | ✅ | A 36-day replay matches batch at every point, with both GDELT streams and with English only |
| English-only live path (`streams`) | ✅ | No waiting for the translated feed, which lags by up to an hour; on the case study English alone keeps the lead times |
| Hand-off: cluster → Atlas → PC | ✅ | 2026-12-04: published 2026-10-01 to 12-02 (12,096 files, none missing; 504 score day documents; 0.2 MB snapshot) in about 16 minutes. The PC loaded the snapshot, caught up 103 batches, then ran 1 minute behind GDELT at about 40 ms of scoring per batch |
| Day-to-day running | ✅ | `run_live.sh resume` continues after a reboot without the cluster. A file GDELT skips holds the feed for 10 minutes instead of 45 |
| Dashboard | ✅ | Location ranking, z, long-run level, PortWatch traffic, alert evidence; windows of 3 to 120 days, all history, or any dates |
| Full history in HDFS | 🔄 running | `dataproc/run_ingest.sh 2022-01-01 2026-12-03`: about 400 s per month, so about 6.5 hours; 55 GB |

### Not done yet, in priority order

1. **The 10 locations.**
   - ✅ PortWatch screening of all 28 chokepoints and 11 ports, 2022 to now: [docs/location_screening/](docs/location_screening/README.md).
   - ✅ Chosen (2026-12-04): Bab el-Mandeb, Suez, Hormuz, Bosporus, Luzon Strait, Taiwan Strait, Baltimore, Panama, Malacca and Dover. They are in `common/locations.yaml`, the rules are in `common/rules.yaml`, and every config refers to both through `common/config.py`; the case-study results are unchanged.
   - Build the FeatureID gazetteer for the 8 new locations from the full history, and review their provisional coordinates and radii.
2. **Score the full history** (2022 to now) on the cluster and publish it to Atlas. Measured at about 1 MB per series-year, four stored series × 10 locations × 5 years is about 200 MB of the 512 MB free tier.
3. **Full backtest and metrics**:
   - ✅ The evaluation is built and tested ([design.md](docs/design.md), section 2): every disruption, recall, warning / impact / event precision (GDACS), lead times, the random-alert and article-count baselines, tune (2022 to 2024) and test (2025 on) splits, and the candidate rule "z ≥ 3 and long-run level ≥ 90%". On the case study it reproduces the published lead times.
   - Run it on the full history once the download and the gazetteer are done: `dataproc/run_backtest.sh` scores both stream settings and evaluates them.
   - Lead time by event type (conflict, weather, accident, slow onset) from the per-disruption output.
4. **Benchmarks** ([benchmark/](benchmark/README.md)):
   - ✅ Built: the full scoring job on one machine against YARN, with strong scaling over 2 to 16 executors; and one scan-heavy subtask in Spark (one machine and cluster), Dask and Hadoop Streaming MapReduce, whose outputs are checked to agree (they do locally).
   - Run `dataproc/run_benchmark.sh` at 1% and 10% now, and at 100% after the full download.
5. **Incremental publishing**: `run_publish.sh` continues from the last published day. Then check on real data that live scores equal the cluster's later recomputation; they should differ only where GDELT files arrived late.
6. Optional: GKG article titles, embeddings and semantic search.

**Known limitations**
- Live scores lack GDELT files that arrive after the wait. The next publish from the cluster replaces them with complete data.
- If a streaming micro-batch fails partway and is re-run, some article counts can be added twice ([stream/README.md](stream/README.md)).
- The Dataproc master's outbound address can change. It must then be added to Atlas' Network Access list again; `run_publish.sh` prints it.

## Repository layout

```
common/          Shared by every path: GDELT format and parser (gdelt.py), scoring rules (scoring.py),
                 MongoDB score store with one document per series per day (score_store.py),
                 rules (rules.yaml), the 10 locations (locations.yaml) and the config loader (config.py)
slice_red_sea/   Red Sea case study: download and filter, PortWatch labels, pandas reference implementation,
                 plots, spot check; config.yaml selects two of the shared locations
batch/           Spark: ingest (ingest_spark.py), scoring and backtest (score_spark.py),
                 live-state snapshot and publishing (bootstrap_live.py)
live/            Kafka producer, snapshot loader (load_snapshot.py), run script (atlas / resume / local),
                 live config (English only, four stored series)
stream/          Spark Structured Streaming scorer, its Redis / MongoDB state, snapshot format (snapshot.py)
serving/         Read-only API and dashboard, replay demo, MongoDB account check
dataproc/        NYU Dataproc runbook and scripts: environment check, smoke run, month run,
                 full-history ingest, publish to Atlas
tests/           Consistency tests
benchmark/       Scaling and engine-comparison benchmarks (Spark, Dask, Hadoop Streaming)
tools/           One-off analyses and inputs: PortWatch location screening, GDACS hazard download
docs/            Design, findings, original proposal
```

## Data sources

[The GDELT Project](https://www.gdeltproject.org/), [IMF PortWatch](https://portwatch.imf.org/).
