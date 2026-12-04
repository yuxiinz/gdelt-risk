# slice_red_sea: Red Sea case study

English · [中文](README.zh.md)

One location (Bab el-Mandeb, with Suez as a control), eight months (Aug 2023 to Mar 2024). The study checked that the score leads the traffic drop before any infrastructure was built. Results and findings are in [docs/findings_red_sea.md](../docs/findings_red_sea.md).

`score.py` is also the **reference implementation**: the Spark batch job and the live path are checked against it point by point.

| File | Purpose |
| --- | --- |
| `config.yaml` | Period, download box and streams; uses the shared rules (`common/rules.yaml`) and two of the shared locations (`common/locations.yaml`) |
| `fetch_filter.py` | Streams the GDELT 15-minute files. `events` keeps regional candidate events of any category; `mentions` keeps the mentions of those events; both record each file's global row count. Can be stopped and resumed |
| `portwatch_labels.py` | Fetches PortWatch daily traffic from ArcGIS (chokepoints: transits; ports, `portwatch_id: portN`: port calls) and labels disruptions; a location may override the `disruption` settings |
| `score.py` | pandas reference implementation: location matching, incidents, signals, normalisation, baseline, long-run level, alerts, evaluation |
| `plot.py` | `figures/*.png`: traffic against z for each location match |
| `spotcheck.py` | Samples 50 events into `spotcheck_sample.csv` for manual review |

```bash
.venv/bin/python slice_red_sea/fetch_filter.py events
.venv/bin/python slice_red_sea/fetch_filter.py mentions
.venv/bin/python slice_red_sea/portwatch_labels.py
.venv/bin/python slice_red_sea/score.py [--config C --out DIR]
.venv/bin/python slice_red_sea/plot.py
```

The environment variables `RISK_CONFIG` and `RISK_DATA` point the same scripts (including `score.py`) at another dataset; the live run and `dataproc/run_publish.sh` use this (see [live/README.md](../live/README.md)).

The download box (`candidate_filter`) is a pre-filter, so it must contain every location's circle and region box. `fetch_filter.py` refuses a box that does not; a box ending at 32°E once silently dropped Suez events ([findings](../docs/findings_red_sea.md)).

Outputs (`data/` is not in git):
- `data/candidates/{events,mentions}/`
- `data/counts/events/`
- `data/portwatch_daily.parquet`
- `data/disruptions.csv`
- `data/results/`: `relevant_events.parquet`, `scores.parquet`, `alerts.csv`, `summary.csv`
