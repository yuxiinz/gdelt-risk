# Global Supply Chain Risk Early-Warning Platform

English · [中文](README.zh.md)

The platform turns the GDELT global news stream into an **early-warning risk score** for ports and maritime chokepoints, and tests against IMF PortWatch traffic whether the score rises before traffic falls. The score is anomaly detection, not a forecast: it measures how unusual local news is compared with each location's own history.

- Original proposal and first architecture draft: [docs/background/](docs/background/)
- Architecture, rules and key decisions as built: [docs/design.md](docs/design.md)
- Results of the Red Sea case study: [docs/findings_red_sea.md](docs/findings_red_sea.md)

## Running the system

This section covers the three ways to run the platform. Remote mode has two halves that meet in MongoDB Atlas:

- **Cluster (NYU Dataproc)**: downloads GDELT history, scores it with Spark and publishes the score history, alerts, PortWatch traffic and a snapshot of the live state to Atlas.
- **Your PC**: loads that snapshot and follows the live 15-minute GDELT feed (producer → Kafka → Spark Streaming → Redis / Atlas); the dashboard reads Redis and Atlas.

![Data flow from the data sources to the dashboard](docs/diagrams/data_flow.svg)

The cluster covers the history up to the last publish; the PC continues from there, so Atlas holds one continuous series. Raw GDELT data never goes to Atlas and the PC keeps no copy of it: the full archive is in HDFS on the cluster, kept current by a daily ingest (Step 3, item 4).

| You want to | Do |
| --- | --- |
| Run the live GDELT feed on one machine | Step 1, then [Local Live](#1-local-live) |
| Replay the Red Sea case study | Step 1, then [Local Replay](#2-local-replay) |
| Continue from a Dataproc snapshot in Atlas | Steps 1 and 2, then [Remote](#3-remote). Follow Step 3 if the snapshot is missing. |

### Step 1. Your PC: tools and code

Running Compose requires Docker with the Compose plugin. The images provide Python, Node, and Java.

```bash
git clone https://github.com/yuxiinz/gdelt-risk.git && cd gdelt-risk
```

For host development, tests, or direct Dataproc task submission, install Python 3.11. Spark tests on the host also require Java 17. [Install uv](https://docs.astral.sh/uv/)

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -r requirements.txt
```

### Step 2. MongoDB Atlas: your own account (once per person)

The project uses one free M0 cluster in Atlas. Accept the project invitation (or create an M0 cluster if you start from scratch), then in Atlas:

1. **Database Access** → Add New Database User: password authentication, role "Read and write to any database". Each person creates their own user.
2. **Network Access** → Add IP Address → Add Current IP Address. Do this again when your network changes.
3. **Connect** → Drivers: copy the connection string `mongodb+srv://<user>:<password>@<cluster host>/` and fill in your user and password.

For the first setup, copy the template and replace the value of `RISK_MONGO` with your connection string. Git ignores the resulting `.env` file.

```bash
cp .env.example .env
chmod 600 .env
```

### Step 3. Cluster: publish history to Atlas

One person does this; everyone then shares the result through Atlas. **If a snapshot is already in Atlas, start [Remote](#3-remote).**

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

### Step 4. Choose a run mode

On a first run, use Init to prepare data, then Run to start the services. Run can also do both. Open the [dashboard](http://localhost:8000) to see the latest scored batch. Use Stop before switching modes. Delete removes the Compose project's containers and networks. Both Stop and Delete preserve the data volumes.

The default commands use each mode's environment file. If your current shell still has overrides from a previous run, clear them first.

```bash
unset RISK_RUN RISK_DATA RISK_CONFIG RISK_REDIS_PREFIX RISK_TOPIC_PREFIX \
  RISK_MONGO_DB RISK_MONGO RISK_COMPOSE_MONGO
```

#### 1. Local Live

Follow the live 15-minute GDELT feed and write scores to local MongoDB. On the first start, `init-local` downloads the history and PortWatch data and computes the initial scores. The history period comes from `live/config_live.yaml`. For a custom period, use at least 28 days to warm up the baseline and end before today in UTC.

**Init**

```bash
docker compose --env-file compose/live.env run --rm --build init-local
```

**Run**

```bash
docker compose --env-file compose/live.env up -d --build
```

**Stop**

```bash
docker compose --env-file compose/live.env stop
```

**Delete**

```bash
docker compose --env-file compose/live.env down
```

#### 2. Local Replay

Replay the Red Sea case study and write scores to local MongoDB. The first start downloads the baseline and replay data. The default run scores history through 2023-12-10 and then replays through 2024-01-15 at 0.5 seconds per batch. The documented Bab el-Mandeb alert occurs at 2023-12-15 18:45 UTC. The dashboard stays available after the replay ends.

**Init**

```bash
docker compose --env-file compose/red-sea.env run --rm --build init-local
```

**Run**

```bash
docker compose --env-file compose/red-sea.env up -d --build
```

**Stop**

```bash
docker compose --env-file compose/red-sea.env stop
```

**Delete**

```bash
docker compose --env-file compose/red-sea.env down
```

#### 3. Remote

Use the `.env` from Step 2 to connect to an Atlas database with a published snapshot. `init-local` loads the snapshot into local Redis. The producer catches up from the snapshot's end, then follows the live GDELT feed. The scorer writes new scores to Atlas. The default database is `gdelt_risk`. If Dataproc published to another database, set the same `RISK_MONGO_DB` in `.env`.

**Init**

```bash
docker compose --env-file .env --env-file compose/atlas.env run --rm --build init-local
```

**Run**

```bash
docker compose --env-file .env --env-file compose/atlas.env up -d --build
```

**Stop**

```bash
docker compose --env-file .env --env-file compose/atlas.env stop
```

**Delete**

```bash
docker compose --env-file .env --env-file compose/atlas.env down
```

This stops the live services on your machine. Scheduled Dataproc jobs run independently. Use one live writer at a time for each Atlas database. Dataproc updates PortWatch data in Atlas. You can request a refresh using Step 3, item 4. [Snapshot refresh instructions](live/README.md#start-from-a-cluster-snapshot-atlas)

### Tests

```bash
.venv/bin/python -m pytest tests/test_spark_matches_pandas.py tests/test_streams.py \
  tests/test_config.py tests/test_producer_wait.py -q                  # no services needed, about 4 min
docker compose --profile local-mongo up -d
.venv/bin/python -m pytest tests/ -q                                    # adds live vs batch, warm start, score store: about 45 min
RUN_NETWORK_TESTS=1 .venv/bin/python -m pytest tests/test_ingest.py -q  # downloads one real day, about 40 s
```

The tests always use the local MongoDB, even when `RISK_MONGO` points at Atlas.

### Case-study results (offline)

Download the full Red Sea study period before running the scoring and plotting scripts on the host. [Case-study data setup](slice_red_sea/README.md) · [Case-study results](docs/findings_red_sea.md)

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
| Day-to-day running | ✅ | Compose continues after a reboot using the saved state. A file GDELT skips holds the feed for 10 minutes instead of 45 |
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
live/            Kafka producer, initialization (init_local.py), snapshot loader (load_snapshot.py),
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
