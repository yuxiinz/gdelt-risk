# serving：API 与 dashboard

[English](README.md) · 中文（组内沟通用；正式文档以英文版为准）

`api.py`（FastAPI）只读取流水线已经维护好的数据，不做计算：
- Redis：当前排名、alert 推送；
- MongoDB（`RISK_MONGO`，例如 Atlas）：按天存储的分数历史（`common/score_store.py`，z 在读取时计算）、alert、批次日志；
- PortWatch 日数据，作为对照：集群发布到 MongoDB `traffic` 时读那里，否则读 `RISK_TRAFFIC` 文件。

```bash
.venv/bin/python -m uvicorn serving.api:app --port 8000
```

连接设置通过环境变量配置：`RISK_CONFIG`、`RISK_REDIS`、`RISK_REDIS_PREFIX`、`RISK_MONGO`、`RISK_MONGO_DB`、`RISK_TRAFFIC`。

| 接口 | 内容 |
| --- | --- |
| `GET /api/meta` | 地点、关联方式、信号、主序列、规则版本、阈值 |
| `GET /api/status` | 最新批次、延迟、处理耗时 |
| `GET /api/ranking` | 各地点当前状态，按 z 从高到低 |
| `GET /api/series?location=&variant=&signal=&days=` 或 `&start=&end=` | 最近 `days` 天（`0` 表示全部历史）或两个日期之间的分数序列；30 天以内为 15 分钟粒度，更长时取每小时、每 6 小时或每天的最大值（见 `resolution`） |
| `GET /api/traffic?location=&days=&start=&end=` | 同一时间窗口的 PortWatch 日数据 |
| `GET /api/alerts?location=&variant=&signal=&limit=` | alert 及证据 |
| `GET /api/stream` | SSE：每条新 alert 推送一次 |

**dashboard**（`../dashboard/` 下的 Vite + React + AmCharts SPA；构建产物在 `static/`）：

```bash
cd dashboard && npm install && npm run build
```

然后按上文启动 uvicorn。`npm run build` 会替换 `serving/static/`（`base: /static/`）。热更新可在 API 跑在 `:8000` 时，在 `dashboard/` 里执行 `npm run dev`（Vite 代理 `/api`）。

界面：
- 顶部状态栏；
- 时间窗口：3、14、30、120 天，全部历史，或任意起止日期；
- 地点排名与 AmCharts 世界地图（仅 `alert_24h` 时脉冲）；
- 三张共享时间轴的 AmCharts XY 图（z、长期水平、PortWatch 流量），鼠标悬停时十字线同步；
- alert 列表及证据：CAMEO 类别、actor、贡献值、样例链接；
- 新 alert 弹出提示。

浅色、深色模式和手机宽度都检查过。

**其他脚本**：
- `run_demo.sh`：回放演示。批处理到 2023-12-10，生成快照，再从 12-11 起每批 0.5 秒回放。可以用 `PACE`、`REPLAY_END` 调整。它用本机 MongoDB，所以启动 API 时不要带 `RISK_MONGO`（`env -u RISK_MONGO ...`）。
- `check_mongo.py`：检查一个 MongoDB 账号（Atlas 可用；课程提供的只能在 JupyterHub 内部访问）能否连接、读写，并估算容量。用法：`RISK_MONGO='<连接串>' .venv/bin/python serving/check_mongo.py`。
