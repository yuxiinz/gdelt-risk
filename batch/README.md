# batch: Spark batch jobs

English · [中文](README.zh.md)

| Job | Input | Output |
| --- | --- | --- |
| `ingest_spark.py`: distributed download | GDELT archive (executors download the 15-minute files in parallel) | `canonical/gdelt_{events,mentions}/stream=/dt=` (one file per partition); `counts/gdelt_{events,mentions}/` |
| `score_spark.py`: scoring | Canonical layer or case-study candidates; config; PortWatch disruptions | `relevant_events/`, `score_15min/location_id=/`, `alerts/`, `summary/`, all under `rules_version=<v>/` |
| `evaluate_spark.py`: backtest evaluation | Output of `score_spark.py`; PortWatch disruptions; GDACS hazards (`tools/fetch_gdacs.py`) | `metrics.csv`, `alerts.csv`, `disruptions.csv` (local): every alert-rule variant against every disruption, with baselines and tune / test splits ([docs/design.md](../docs/design.md), section 2) |
| `bootstrap_live.py`: live snapshot and publishing | Output of `score_spark.py`; the last 31 days of mentions; optional PortWatch traffic (`--traffic`) | The live scorer's complete state as of `period.end`, straight into Redis (`--target redis`) or as a snapshot in MongoDB for `live/load_snapshot.py` (`--target snapshot`); plus the history of the configured series as day documents, the alerts and the traffic in MongoDB (`--mongo`, default `$RISK_MONGO`). Every write runs on the driver (see [stream/README.md](../stream/README.md)) |

In `score_spark.py`, the steps that grow with data volume run in Spark SQL: event filtering, location matching (broadcast join), incident chaining (window functions), the mention join, 24-hour window expansion, and global volume aggregation. Each series is small (about 245k points for 7 years), so the per-series steps run through `groupBy().applyInPandas()` calling `common/scoring.py`: baseline, long-run level, alert hysteresis, normalisation.

```bash
.venv/bin/python batch/ingest_spark.py --start 2023-12-15 --end 2023-12-15 --out /tmp/gdelt-risk
.venv/bin/python batch/score_spark.py --config slice_red_sea/config.yaml \
  --events <events> --mentions <mentions> --counts <counts> --disruptions slice_red_sea/data/disruptions.csv --out <dir>
.venv/bin/python batch/bootstrap_live.py --config <cfg> --batch-out <dir> --mentions <mentions> --counts <counts>
```

- Run with plain `python`, the jobs use `local[*]`. On the cluster, submit them through `dataproc/submit.sh` (YARN, client mode, UTC).
- Only batches inside `period` are read, as if the system had started cold at the beginning of the period.

**Before scaling to the full data**:
- location matching is currently a cross join of every event with every location; with 56 locations, events should first be bucketed by a latitude / longitude grid;
- the dense grid (location × variant × signal × 15 minutes) reaches about 165M rows over 7 years, so production runs should compute only the primary variant.
