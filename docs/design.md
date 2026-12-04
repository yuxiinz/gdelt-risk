# Design and Key Decisions

English · [中文](design.zh.md)

This document describes **the system as built** and the reasoning behind each decision. The original proposal and first architecture draft are in [background/](background/).

## 1. Architecture

The system runs in three places. Each holds only what it needs.

```
 NYU Dataproc (HDFS + YARN): batch layer
   GDELT archive ─▶ ingest_spark.py ─▶ HDFS canonical layer ─▶ score_spark.py ─▶ scores, alerts, backtest
   PortWatch ─▶ portwatch_labels.py ─▶ daily traffic, disruption labels              │
                                         bootstrap_live.py --target snapshot (driver only)
                                                                                     ▼
 MongoDB Atlas (free M0): hand-off and serving
   scores_day (one document per series per day) · alerts · traffic · snapshot of the live state · batch log
                 │ load_snapshot.py                         ▲ appends new points        ▲ reads
                 ▼                                          │                           │
 PC (or a small VM): speed layer                            │                           │
   GDELT every 15 min ─▶ producer.py ─▶ Kafka ─▶ scorer.py (Spark Streaming) ◀─▶ Redis  │
   in-order catch-up,    one topic,     same rules as batch    hot state        │       │
   short wait if skipped  one partition                                         └─▶ api.py + dashboard
```

| Pipeline in the original design | Implementation |
| --- | --- |
| P1 live monitoring and alerts | `live/producer.py` → Kafka → `stream/scorer.py` → Redis (state, ranking, alert push) and MongoDB (history) → `serving/api.py` |
| P2 historical data and baselines | `batch/ingest_spark.py` (archive), `batch/score_spark.py` (scores, baselines), `batch/bootstrap_live.py` (snapshot and history for the speed layer, through Atlas) |
| P3 backtesting and evaluation | `batch/score_spark.py` computes all historical scores in one batch run, then matches them with PortWatch disruptions. As long as every rule uses only data available at time t, this is equivalent to replaying events one by one, and orders of magnitude faster |

All three paths (the pandas reference implementation, the Spark batch job and the live scorer) share one copy of the rules, `common/scoring.py`. The tests in `tests/` check that they agree point by point (section 5).

## 2. Scoring rules (v2)

Rules and locations live in `slice_red_sea/config.yaml` (case study) and `live/config_live.yaml` (live run) and are versioned by `rules.version`. Outputs are partitioned by `rules_version=`, so results from different versions can sit side by side. Two config keys choose inputs and outputs without changing the rules: `streams` (which GDELT streams, section 4) and `series` (which variant × signal pairs are scored live and stored in MongoDB, section 6).

1. **Event selection**: CAMEO root categories 13, 14, 15, 17, 18, 19 and 20, each with a severity weight (for example 1.0 for 20 and 0.3 for 13; 0.7 for 143, strikes, and 1.0 for 191, blockades). Events whose GDELT date is more than 7 days before they were added are dropped.
2. **Location matching**, four variants computed side by side for comparison:
   - circle: 50 km radius, city-level geocodes;
   - gazetteer: circle plus a FeatureID allowlist; **this is the primary variant**;
   - region: a bounding box;
   - region + country: the box plus country-level geocodes.
3. **Incidents**: events at the same location, with the same CAMEO root and the same actor pair, are chained into one incident when consecutive events are at most 6 hours apart. **The incident's weight is that of its first event.**
4. **Article counting**: an (incident, URL) pair counts as a new article the first time it is seen, and again if the URL reappears after more than 30 days. Only mentions of registered events added within the last 30 days are counted. A mention is available from the 15-minute batch it arrives in.
5. **Signal**: `S(t) = Σ s_i · ln(1 + n_i(t))`, where n_i(t) is the number of new articles in the last 24 hours. An event-weighted signal and a plain article count are computed alongside it as comparisons.
6. **Normalisation**: `S_norm = S / factor`. The factor is the global event volume of the last 24 hours divided by the median of that rolling value over the previous 28 days (updated daily), with a floor of 0.25.
7. **Baseline**: every day at 00:00 UTC, the median and 1.4826 × MAD of `S_norm` over the previous 28 days, excluding the last 24 hours. σ has a floor of ln 2. `z = (S_norm − μ) / σ`.
8. **Long-run level** `level_pct`: the percentile of the current value among all earlier values. Unlike z, it does not fall back while risk persists.
9. **Alerts**: fire when z ≥ 3 with at least 2 events in the window; re-arm only after z drops below 2 (hysteresis).
10. **Evaluation**: a disruption is at least 3 consecutive days on which the 3-day mean of PortWatch daily traffic is below 75% of the baseline (the same weekday over the previous 8 weeks). Episodes no more than 7 days apart are merged. Lead time is computed for windows of 14 and 30 days before onset.

How the rules evolved from v0 through v2, and why, is in [findings_red_sea.md](findings_red_sea.md#rule-versions). The point of v2 is that **every definition uses only data available at time t**. v1 had three places that used later data: the full-period median, the incident's maximum weight, and URL de-duplication over all history. No live system can reproduce results that depend on the future.

## 3. Storage: each store has a specific reader

| Store | Contents | Who reads it and why it is needed |
| --- | --- | --- |
| HDFS (Parquet) | Canonical Events / Mentions, partitioned by `stream=` and `dt=` with one file per partition; `relevant_events`, `score_15min`, `alerts` | Full scans in Spark for backtests, baselines and benchmarks; the data is larger than one machine. Raw zips are not kept: GDELT itself is the permanent archive |
| Kafka | One topic with one partition; message kinds `events`, `mentions`, `marker` | Decouples consumers; a failed consumer resumes from its offset; history can be replayed |
| Redis | Event registry, incident chain state, last sighting of each (unit, URL), per-bin counts, global volume, alert state, current ranking; pub/sub alert push | The scorer needs thousands of millisecond reads and writes per batch. The state can be rebuilt from a batch snapshot, so losing it is harmless |
| MongoDB (Atlas) | Score history as one document per series per day (`scores_day`, 96 slots: `S_norm`, `level_pct`, `n_events`, plus that day's `mu` / `sigma`; z is derived), alerts with evidence, PortWatch daily traffic, batch log, the latest live-state snapshot | The live baseline and long-run level need each series' history (read incrementally, one new day at a time); the dashboard queries by location and time range; alerts are nested documents; the snapshot carries the cluster's state to the live machine |

Deliberately not stored: historical raw zips; raw events in MongoDB (they duplicate HDFS and nothing queries them); the full GKG (not used yet).

## 4. Problems found during implementation and the resulting design

| Problem | How it was found | Design |
| --- | --- | --- |
| Three Kafka topics give no ordering across topics. Spark splits each micro-batch's quota between topics by backlog, so it can read batch t's mentions and marker before its events | 13,864 mismatches in the live-vs-batch test | One topic with one partition, giving a total order; a batch is scored only when its marker arrives |
| PySpark's `collect()` converts timestamps using the **machine's time zone**, ignoring the session time zone, so events were registered 5 hours early | 2,178 mismatches in the same test | Times leave Spark as epoch seconds or UTC strings; `dataproc/submit.sh` forces UTC on every node |
| Batch rules used later data (section 2) | Checking each rule while designing the live path | Rules v2 |
| A failed micro-batch could lose data, because Kafka chunks were marked as applied before they were processed | One failed smoke test | Chunks are marked applied only after processing |
| The real GDELT feed: batch stamps can be published before their wall-clock time; the translated feed often lags by more than an hour; files listed in `lastupdate` can still return 404; some files arrive minutes late | First run on the real feed (2026-12-03) | The producer publishes strictly in order and waits until all files of the configured streams are available; a file still missing after a 45-minute grace period is recorded as missing. On 2026-12-04 GDELT skipped three English event files in a row, which held every later batch for 45 minutes each, so the wait drops to 10 minutes once GDELT has published that kind of file for a later batch |
| Besides 500 GB of space, the NYU HDFS quota limits each user to **300,000 files** | Dataproc environment check | One file per (stream, day) partition: about 23,000 files for 8 years |
| NYU Dataproc defaults to cluster deploy mode with 2 executors × 1 core × 2 GB per job | Same check | `submit.sh` uses client mode with 4 × 2 cores × 4 GB by default, adjustable |
| The case-study download box ended at 32°E, but the 90 km Suez circle reaches 31.4°E, so the reference silently lacked 90 Suez events | The first two-month cluster run, which reads the unfiltered archive, disagreed with the reference | Box widened to 31–52°E; `fetch_filter.check_candidate_box` rejects a box that does not contain every circle and region box; case study downloaded again (Suez control: 9 → 8 quiet-period false alarms, Bab el-Mandeb unchanged) |
| The Atlas access list cannot follow Dataproc executors, whose addresses change with autoscaling | Designing the hand-off | Every write to Atlas runs on the driver, i.e. the master node |

**Latency versus completeness.** A short grace period gives timely scores but drops late translated files; a long one gives complete data but makes the dashboard lag. Two levers address this:
- **`streams` in the config** chooses the GDELT streams for every component (batch, snapshot, producer, live scorer). With `[english]` the live path never waits for the translated feed, so a batch is scored minutes after GDELT publishes it instead of up to an hour later. The cost is non-English coverage: about 25% of Bab el-Mandeb's and 50% of Suez's relevant events in the case study. On that case, English only left the lead times unchanged (circle 21.6 days, gazetteer 28.9 vs 28.8) and changed quiet-period false alarms by at most one for Bab el-Mandeb. The live config uses English only; the case study keeps both, and the full backtest compares the two per location. The marker carries the producer's streams and the scorer refuses a mismatch, because the global volume used for normalisation depends on them.
- **A lambda architecture.** The speed layer gives timely but possibly incomplete scores. The batch layer recomputes from the complete archive and republishes; its documents replace the live ones for the same days, and a new snapshot refreshes the live state. On the shared course cluster this runs on demand rather than on a nightly schedule.

## 5. Consistency guarantees (`tests/`)

| Test | What it guarantees | Requires |
| --- | --- | --- |
| `test_spark_matches_pandas.py` (5 tests) | The Spark batch job matches the pandas reference: location matches, incident grouping, 562k score points, alerts, summary | Case-study data |
| `test_live_matches_batch.py` (3 tests × 2 stream settings) | A replay of 36 days (3,456 batches) through Kafka, Spark Streaming, Redis and MongoDB matches batch point by point, with both streams and with English only | Docker services |
| `test_warm_start.py` (5 tests × all series / the live subset) | Batch up to Dec 5 + snapshot + live continuation equals one batch run over the whole period, which also confirms the rules use only data available at time t; the snapshot stored in MongoDB and replayed by `load_snapshot.py` gives exactly the Redis contents of writing directly; only the configured series are stored | Docker services |
| `test_producer_wait.py` (4 tests) | When the live producer releases a batch with a missing GDELT file: at once when complete, after 10 minutes once GDELT is ahead, otherwise after 45 | None (GDELT faked) |
| `test_score_store.py` (3 tests) | Day documents give back exactly what was written, for batch publishing and for live 15-minute updates across midnight | Local MongoDB |
| `test_ingest.py` (3 tests) | The distributed downloader reads the same files and rows as the case study, and scoring the full canonical data matches scoring the case-study candidates | `RUN_NETWORK_TESTS=1` |
| `test_streams.py` (3 tests) | With `streams: [english]`, pandas and Spark still agree point by point, and the English-only inputs are a strict subset of the two-stream inputs; `test_live_matches_batch.py` runs for both settings | Slice data |
| `test_config.py` (3 tests) | The case-study download box contains every location circle and region box (a box ending at 32°E silently dropped Suez events; found by the cluster run) | — |

On NYU Dataproc, `dataproc/run_smoke.sh` uses the same comparison to confirm that YARN and local mode give identical results.

## 6. Cloud deployment, operations and teamwork

**Deployment.** The batch layer (HDFS archive, scoring, backtests, benchmarks) runs on Dataproc. The speed layer does not run on the course cluster:
- the cluster has no Kafka;
- a long-running streaming job would hold shared executors indefinitely;
- processes end when the browser SSH session closes.

Instead, the speed layer runs on a PC (or a small cloud VM). It only needs to be on while it should score: after a restart the producer catches up in order from the GDELT archive.

**Hand-off through MongoDB Atlas (implemented 2026-12-03; first real run 2026-12-04).** The cluster cannot reach the PC and the PC cannot read HDFS, so the two meet in an Atlas M0 cluster (512 MB), which both can reach (diagram in section 1).
- **The cluster publishes from the driver (master node) only**, so Atlas' Network Access list holds one cluster address instead of the changing executor addresses. A few hundred MB is small enough for one writer.
- **Batch overwrites live.** Score documents are keyed by series and day, alerts by series and time. Live documents are marked `source: live`, and a later publish of the same days replaces them with complete data (late GDELT files).
- **Snapshot as of T** (`stream/snapshot.py`): `bootstrap_live.py --target snapshot` records its Redis writes as operations and stores them compressed in Atlas, together with the config it used. Only the latest snapshot is kept: new chunks are written first, then the pointer, then old chunks are deleted. On the PC, `live/load_snapshot.py` replays the operations into Redis and writes that config for the scorer and producer, which then catch up from T. The warm-start test checks that this path gives exactly the Redis contents of writing directly, and that continuing from it equals one batch run.
- **Configured series** (config key `series`): the live config stores four series per location (gazetteer × three signals, circle × incident); the batch job still computes all twelve into HDFS.
- **PortWatch** is fetched on the master, which has internet access. Its disruption labels feed the evaluation; its daily traffic goes to Atlas for the dashboard.
- **The course MongoDB account cannot be used**: its host only resolves inside the course JupyterHub, so neither the PC nor the cluster can reach it.

**First real run (2026-12-04).**
- `run_publish.sh 2026-10-01 2026-12-02` took about 16 minutes: download 524 s (12,096 files, none missing), scoring 231 s, publishing 193 s. It published 504 score day documents, 25 alerts and a snapshot of 7,448 operations (0.2 MB compressed).
- The PC loaded the snapshot and caught up 103 batches. After that it ran about 1 minute behind GDELT, at about 40 ms of scoring per batch.
- The curve is continuous across the hand-off, and the document source switches from `batch` to `live` at T.

**Operations**

| When | Command | Where |
| --- | --- | --- |
| Once: full history into HDFS (independent of locations and rules) | `dataproc/run_ingest.sh 2022-01-01 <yesterday>` | Cluster |
| First start, or to take a newer history (late files, new rules or locations) | `dataproc/run_publish.sh <start> <end>`, then `./live/run_live.sh atlas` | Cluster, then PC |
| Every day: after a stop or reboot | `./live/run_live.sh resume` (Redis state kept in a Docker volume) | PC |
| Looking at any period | Dashboard window: 3 to 120 days, all history, or From / To dates | Browser |

**Storage budget.** One document per 15-minute point would cost about 220 bytes, i.e. 8 MB per series-year. Day documents measure about 2.7 KB, i.e. **about 1 MB per series-year**, and are still updated every 15 minutes. The planned scope of four series × 10 locations × 5 years is about 200 MB. With alerts, PortWatch traffic and the snapshot, that leaves headroom for live appends. All other variants stay in HDFS.

**Redis** runs on the same machine as the scorer: it needs low latency and can be rebuilt from a snapshot. Connection strings live in environment variables or `.env` only.

**Team conventions**

| Area | Convention |
| --- | --- |
| Code | GitHub repository; everyone works on their own branch and runs `pytest tests/` before merging; on the cluster, `git clone` and `git pull` replace zip uploads |
| Raw data in HDFS | Downloaded once by one person and shared read-only with ACLs: `hdfs dfs -setfacl -R -m user:<teammate>_nyu_edu:r-x <dir>`, plus `--x` on parent directories |
| Experiment outputs | Everyone writes to their own output directory; changing the rules means changing `rules.version` |
| Shared services | MongoDB databases by purpose (`gdelt_risk_demo` written by one person only, one database per person for experiments); personal prefixes for Redis and Kafka (`--redis-prefix`, `--topic-prefix`) |
| Secrets | Never committed |
