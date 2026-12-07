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
| `GET /api/series?location=&variant=&signal=&days=` or `&start=&end=` | Score series for the last `days` days (`0` = all history) or between two dates; 15-minute points up to 30 days, longer windows bucketed to the maximum per hour, 6 hours or day (`resolution`) |
| `GET /api/traffic?location=&days=&start=&end=` | PortWatch daily traffic for the same window |
| `GET /api/alerts?location=&variant=&signal=&limit=` | Alerts with evidence |
| `GET /api/alert_news?location=&time=&variant=&signal=` | News / evidence links for one alert (fills missing sample URLs; may mark approximate) |
| `GET /api/stream` | Server-sent events: one message per new alert |

**Dashboard** (Vite + React + AmCharts SPA in `../dashboard/`; build output in `static/`):

```bash
cd dashboard && npm install && npm run build
```

Then start uvicorn as above. `npm run build` replaces `serving/static/` (`base: /static/`). For hot reload, run `npm run dev` in `dashboard/` with the API on `:8000` (Vite proxies `/api`).

UI:
- a status bar;
- a time window: 3, 14, 30 or 120 days, all history, or any From / To dates (date inputs mirror the visible window when a day preset is active);
- a sortable location ranking table and an AmCharts world map (all locations pulse; ranking still shows `alert_24h`);
- three AmCharts XY charts on a shared time axis (z, long-run level, PortWatch traffic): synchronised crosshair, `?` help tips, drag to pan, scroll to zoom, shift+scroll to pan; series charts load lazily so AmCharts XY is not in the main JS chunk;
- the alert list with evidence: CAMEO category, actors, contribution, sample links (lazy `/api/alert_news` when URLs are missing);
- a notification for each new alert.

Checked in light mode, dark mode and at phone width.

**Other scripts**:
- `run_demo.sh`: the replay demo. Runs batch up to 2023-12-10, takes a snapshot, then replays from 12-11 at 0.5 s per batch. Adjust with `PACE` and `REPLAY_END`. It uses the local MongoDB, so start the API without `RISK_MONGO` (`env -u RISK_MONGO ...`).
- `check_mongo.py`: checks whether a MongoDB account (Atlas works; the course-provided one is only reachable inside JupyterHub) can connect, read and write, and estimates capacity. Usage: `RISK_MONGO='<connection string>' .venv/bin/python serving/check_mongo.py`.
