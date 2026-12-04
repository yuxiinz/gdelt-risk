# Global Supply Chain Risk Early-Warning Platform

English · [中文](README.zh.md)

The platform turns the GDELT global news stream into an **early-warning risk score** for ports and maritime chokepoints, and tests against IMF PortWatch traffic whether the score rises before traffic falls. The score is anomaly detection, not a forecast: it measures how unusual local news is compared with each location's own history. This is a final project for the NYU Big Data course.

- Original proposal and first architecture draft: [docs/background/](docs/background/)
- Architecture, rules and key decisions as built: [docs/design.md](docs/design.md)
- Results of the Red Sea case study: [docs/findings_red_sea.md](docs/findings_red_sea.md)

## Status (2026-12-03)

So far the platform covers two locations, the Bab el-Mandeb Strait and the Suez Canal. Every layer runs on real data and is covered by point-by-point consistency tests.

| Component | Status | Notes |
| --- | --- | --- |
| Red Sea case study | ✅ | Aug 2023 to Mar 2024. With a 50 km radius, the score alerted 21.6 days before traffic fell, with no false alarms in the quiet period. Matching news to locations needs a FeatureID gazetteer, not just a radius |
| Scoring rules v2 | ✅ | Every rule uses only data available at time t, which is what lets the live and batch results agree |
| Spark batch job `batch/score_spark.py` | ✅ | Matches the pandas reference implementation at every point (562k score points) |
| Distributed GDELT ingest `batch/ingest_spark.py` | ✅ | Writes one file per partition; output matches the case-study data |
| Live path: producer → Kafka → Spark Streaming → Redis / MongoDB | ✅ | A 36-day replay matches batch at every point; about 50 ms of scoring per 15-minute batch |
| Warm start (batch snapshot → live continuation) | ✅ | Matches a single batch run over the whole period at every point |
| Dashboard (FastAPI + server-sent events) | ✅ | Location ranking, z, long-run level, PortWatch traffic, alert evidence |
| Live GDELT feed | ✅ | Ran on 2026-12-03; handles the translated feed's lag and late files |
| NYU Dataproc: environment check, 2-day end-to-end run | ✅ | Results on YARN and in local mode are identical |
| NYU Dataproc: two months of real data | ✅ | `run_month.sh 2023-11-01 2023-12-31`: 23,424 files and 44M rows downloaded in 607 s on 8 × 4 cores; every score point and alert matches the local pandas reference |
| Live path on English only (`streams`) | ✅ | The live config no longer waits for the translated feed; on the case study English alone keeps the lead times |
| Hand-off: cluster → MongoDB Atlas → PC | 🔄 | `dataproc/run_publish.sh` and `./live/run_live.sh atlas` are written and tested locally (the snapshot path gives exactly the direct Redis state); first real run pending. Atlas is reachable from the PC and the Dataproc master |

**Next steps**, in priority order:

1. Extend the location table to 50 ports and 6 chokepoints, each with a FeatureID gazetteer, and move the rules and locations from the case-study config into `common/`.
2. Ingest the full history on Dataproc. 2019 to the present is about 87 GB; the quota is 500 GB and 300k files.
3. Run the full backtest and compute the metrics:
   - event precision, using GDACS and PortWatch disruption events;
   - impact precision and recall;
   - lead time by event type;
   - two baselines for comparison (random alerts, naive article count);
   - a held-out check of the candidate rule "z plus long-run level".
4. Benchmarks at 1%, 10% and 100% of the data: one machine against the cluster, and Spark against MapReduce and Dask.
5. Run the hand-off for real: publish two recent months from the cluster to Atlas and continue live on the PC (the full end-to-end MVP).
6. Automate the nightly batch run and snapshot, so late GDELT files are backfilled.
7. Optional: GKG article titles, embeddings and semantic search.

## Repository layout

```
common/          Shared by all paths: GDELT file format and parser (gdelt.py), scoring rules (scoring.py)
slice_red_sea/   Red Sea case study: download and filter, PortWatch labels, pandas reference implementation,
                 plots, spot check; config.yaml holds the current rules and locations
batch/           Spark: scoring (score_spark.py), distributed ingest (ingest_spark.py), live snapshot (bootstrap_live.py)
live/            Kafka producer (live and replay modes), script for running on the real feed
stream/          Spark Structured Streaming scorer with Redis / MongoDB state
serving/         Read-only API and dashboard, replay demo, MongoDB account check
dataproc/        NYU Dataproc runbook and scripts
tests/           Consistency tests
docs/            Design, findings, original proposal
```

## Reproducing the results

### 0. Environment

Requires Python 3.11 ([uv](https://docs.astral.sh/uv/) recommended), Java 17 and Docker.

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -r requirements.txt
```

### 1. Case-study data (about 15 minutes; streams about 10 GB and stores about 470 MB)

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
.venv/bin/python -m pytest tests/test_spark_matches_pandas.py -q        # Spark vs pandas, about 1.5 min
docker compose up -d
.venv/bin/python -m pytest tests/ -q                                    # adds live vs batch and warm start, about 13 min
RUN_NETWORK_TESTS=1 .venv/bin/python -m pytest tests/test_ingest.py -q  # downloads one real day, about 40 s
```

### 4. Replay demo (history replayed as a live stream)

```bash
docker compose up -d
./serving/run_demo.sh            # batch to 2023-12-10 -> snapshot -> scorer -> replay from 12-11 at 0.5 s per batch
.venv/bin/python -m uvicorn serving.api:app --port 8000      # http://localhost:8000
./serving/run_demo.sh stop
```

When the replay reaches 2023-12-15 18:45 UTC, Bab el-Mandeb raises a live alert. Its evidence includes reports of a cargo ship in the Red Sea hit by a projectile launched from Yemen. The alert comes about 3.5 days before PortWatch traffic starts to fall.

### 5. Live GDELT feed

```bash
docker compose up -d
export RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data
.venv/bin/python slice_red_sea/fetch_filter.py events        # backfill the period in live/config_live.yaml (about a month)
.venv/bin/python slice_red_sea/fetch_filter.py mentions
.venv/bin/python slice_red_sea/portwatch_labels.py
unset RISK_CONFIG RISK_DATA
./live/run_live.sh               # batch -> snapshot -> scorer + producer (checks GDELT every 60 s)
RISK_CONFIG=live/config_live.yaml RISK_TRAFFIC=live/data/portwatch_daily.parquet \
  .venv/bin/python -m uvicorn serving.api:app --port 8001
./live/run_live.sh stop
```

To use another period, edit `period` in `live/config_live.yaml`; `start` must be at least 28 days before `end`.

### 6. NYU Dataproc

See [dataproc/README.md](dataproc/README.md): environment check → 2-day end-to-end run → two months of real data → publish to Atlas. The code reaches the cluster with `git clone`.

## Data sources

[The GDELT Project](https://www.gdeltproject.org/), [IMF PortWatch](https://portwatch.imf.org/).
