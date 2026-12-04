# Global Supply Chain Risk Early-Warning Platform

English · [中文](README.zh.md)

The platform turns the GDELT global news stream into an **early-warning risk score** for ports and maritime chokepoints, and tests against IMF PortWatch traffic whether the score rises before traffic falls. The score is anomaly detection, not a forecast: it measures how unusual local news is compared with each location's own history.

- Original proposal and first architecture draft: [docs/background/](docs/background/)
- Architecture, rules and key decisions as built: [docs/design.md](docs/design.md)
- Results of the Red Sea case study: [docs/findings_red_sea.md](docs/findings_red_sea.md)

## Status (2026-12-04)

**The minimal end-to-end system runs on real data.** The NYU Dataproc cluster downloads and scores GDELT, then publishes the score history and a snapshot of the live state to MongoDB Atlas. A PC loads that snapshot and continues on the live 15-minute GDELT feed, about one minute behind GDELT. The run so far covered two locations, the Bab el-Mandeb Strait and the Suez Canal; the platform's 10 locations are now configured, with the gazetteer for the 8 new ones still to build. Every layer is covered by point-by-point consistency tests.

```
 NYU Dataproc: batch layer             MongoDB Atlas: hand-off and serving      PC: speed layer
 GDELT archive ─▶ HDFS canonical ─▶    score history (day documents) ◀─────┐   GDELT 15-min feed ─▶ producer ─▶ Kafka
   Spark scoring, backtests ─publish─▶ alerts, PortWatch traffic           │                                   │
 PortWatch ─▶ traffic, labels          snapshot of the live state ─load─▶ Redis ◀─▶ scorer (Spark Streaming) ◀─┘
                                                     ▲                            │ appends new points
                                                     └──── API + dashboard ◀──────┘ (ranking, alert push from Redis)
```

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

## Reproducing the results

### 0. Environment

Requires Python 3.11 ([uv](https://docs.astral.sh/uv/) recommended), Java 17 and Docker.

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -r requirements.txt
```

### 1. Case-study data (about 15 minutes; streams about 10 GB and stores about 500 MB)

```bash
.venv/bin/python slice_red_sea/fetch_filter.py events      # 2023-08-01 to 2024-03-31; keeps only regional candidates
.venv/bin/python slice_red_sea/fetch_filter.py mentions    # articles mentioning those events
.venv/bin/python slice_red_sea/portwatch_labels.py         # PortWatch daily traffic and disruption labels
```

### 2. Batch results

```bash
.venv/bin/python slice_red_sea/score.py          # pandas reference -> slice_red_sea/data/results/
.venv/bin/python slice_red_sea/plot.py           # -> slice_red_sea/figures/
.venv/bin/python batch/score_spark.py --config slice_red_sea/config.yaml \
  --events slice_red_sea/data/candidates/events --mentions slice_red_sea/data/candidates/mentions \
  --counts slice_red_sea/data/counts/events --disruptions slice_red_sea/data/disruptions.csv \
  --out slice_red_sea/data/spark
```

### 3. Tests

```bash
.venv/bin/python -m pytest tests/test_spark_matches_pandas.py tests/test_streams.py \
  tests/test_config.py tests/test_producer_wait.py -q                  # no services needed, about 4 min
docker compose up -d
.venv/bin/python -m pytest tests/ -q                                    # adds live vs batch, warm start, score store: about 25 min
RUN_NETWORK_TESTS=1 .venv/bin/python -m pytest tests/test_ingest.py -q  # downloads one real day, about 40 s
```

The tests always use the local MongoDB, even when `RISK_MONGO` points at Atlas.

### 4. The full system: cluster → Atlas → PC

1. **Atlas**: create a free M0 cluster and a database user. Add the PC's address and the Dataproc master's address to Network Access. Check both with `serving/check_mongo.py` ([serving/README.md](serving/README.md)).
2. **Cluster** ([dataproc/README.md](dataproc/README.md), step 4): `dataproc/run_publish.sh <start> <end>` downloads the period, scores it with `live/config_live.yaml`, and publishes the history, alerts, PortWatch traffic and the live-state snapshot to Atlas.
3. **PC** ([live/README.md](live/README.md)):
   ```bash
   echo "export RISK_MONGO='mongodb+srv://USER:PASSWORD@<cluster host>/'" > .env && chmod 600 .env   # once; git-ignored
   source .env && docker compose up -d
   ./live/run_live.sh atlas          # load the snapshot, catch up from its end, then follow the live feed
   RISK_CONFIG=live/run/config.yaml .venv/bin/python -m uvicorn serving.api:app --port 8000    # http://localhost:8000
   ./live/run_live.sh stop           # later: ./live/run_live.sh resume (no cluster needed)
   ```

### 5. Replay demo (history replayed as a live stream; local MongoDB)

```bash
docker compose up -d
./serving/run_demo.sh            # batch to 2023-12-10 -> snapshot -> scorer -> replay from 12-11 at 0.5 s per batch
env -u RISK_MONGO RISK_REDIS_PREFIX=demo: RISK_MONGO_DB=gdelt_risk_demo .venv/bin/python -m uvicorn serving.api:app --port 8000      # http://localhost:8000
./serving/run_demo.sh stop
```

When the replay reaches 2023-12-15 18:45 UTC, Bab el-Mandeb raises a live alert. Its evidence includes reports of a cargo ship in the Red Sea hit by a projectile launched from Yemen. The alert comes about 3.5 days before PortWatch traffic starts to fall.

### 6. Live GDELT feed without the cluster (local MongoDB)

```bash
docker compose up -d
export RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data
.venv/bin/python slice_red_sea/fetch_filter.py events        # backfill the period in live/config_live.yaml (about a month)
.venv/bin/python slice_red_sea/fetch_filter.py mentions
.venv/bin/python common/portwatch.py
unset RISK_CONFIG RISK_DATA
./live/run_live.sh local         # batch -> snapshot -> scorer + producer, all on this machine
env -u RISK_MONGO RISK_CONFIG=live/config_live.yaml RISK_TRAFFIC=live/data/portwatch_daily.parquet \
  .venv/bin/python -m uvicorn serving.api:app --port 8001
./live/run_live.sh stop
```

To use another period, edit `period` in `live/config_live.yaml`; `start` must be at least 28 days before `end`.

### 7. NYU Dataproc

See [dataproc/README.md](dataproc/README.md): environment check → 2-day end-to-end run → two months of real data → full history → publish to Atlas. The code reaches the cluster with `git clone`.

## Data sources

[The GDELT Project](https://www.gdeltproject.org/), [IMF PortWatch](https://portwatch.imf.org/).
