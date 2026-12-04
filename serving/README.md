# serving: API and dashboard

English · [中文](README.zh.md)

`api.py` (FastAPI) only reads data the pipeline already maintains; it computes nothing:
- Redis: current ranking and alert push;
- MongoDB (`RISK_MONGO`, e.g. Atlas): score history as day documents (`common/score_store.py`; z is derived on read), alerts, batch log;
- PortWatch daily traffic for comparison: MongoDB `traffic` when the cluster published it there, else the `RISK_TRAFFIC` file.

```bash
.venv/bin/python -m uvicorn serving.api:app --port 8000
```

Connections are set through environment variables: `RISK_CONFIG`, `RISK_REDIS`, `RISK_REDIS_PREFIX`, `RISK_MONGO`, `RISK_MONGO_DB`, `RISK_TRAFFIC`.

| Endpoint | Returns |
| --- | --- |
| `GET /api/meta` | Locations, location matches, signals, primary series, rules version, thresholds |
| `GET /api/status` | Latest batch, lag, processing time |
| `GET /api/ranking` | Current state of each location, highest z first |
| `GET /api/series?location=&variant=&signal=&days=` | Score series (15-minute points up to 30 days, hourly maxima beyond that) |
| `GET /api/traffic?location=&days=&end=` | PortWatch daily traffic |
| `GET /api/alerts?location=&variant=&signal=&limit=` | Alerts with evidence |
| `GET /api/stream` | Server-sent events: one message per new alert |

**Dashboard** (`static/index.html`):
- a status bar;
- the location ranking;
- three charts on a shared time axis (z, long-run level, PortWatch traffic) with a synchronised crosshair;
- the alert list with evidence: CAMEO category, actors, contribution, sample links;
- a notification for each new alert.

Checked in light mode, dark mode and at phone width.

**Other scripts**:
- `run_demo.sh`: the replay demo. Runs batch up to 2023-12-10, takes a snapshot, then replays from 12-11 at 0.5 s per batch. Adjust with `PACE` and `REPLAY_END`.
- `check_mongo.py`: checks whether a MongoDB account (Atlas works; the course-provided one is only reachable inside JupyterHub) can connect, read and write, and estimates capacity. Usage: `RISK_MONGO='<connection string>' .venv/bin/python serving/check_mongo.py`.
