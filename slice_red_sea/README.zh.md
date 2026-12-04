# slice_red_sea：红海纵向切片

[English](README.md) · 中文（组内沟通用；正式文档以英文版为准）

一个地点（Bab el-Mandeb，另加 Suez 作对照），8 个月（2023-08 至 2024-03）。在搭建基础设施之前，先验证分数能否领先流量下降。结果与发现见 [docs/findings_red_sea.md](../docs/findings_red_sea.zh.md)。

`score.py` 同时是**参考实现**：Spark 批处理和实时链路都以它为标准做逐点比较。

| 文件 | 作用 |
| --- | --- |
| `config.yaml` | 区间、下载框和流；引用共享的规则（`common/rules.yaml`）和其中两个共享地点（`common/locations.yaml`） |
| `fetch_filter.py` | 流式下载 GDELT 15 分钟文件。`events` 保留区域候选事件（不限类别）；`mentions` 保留这些事件的报道；另记录每个文件的全球行数。可以断点续跑 |
| `portwatch_labels.py` | 从 ArcGIS 拉取 PortWatch 日流量（咽喉点为过境船次；港口 `portwatch_id: portN` 为靠港次数），判定 disruption；每个地点可以单独覆盖 `disruption` 设置 |
| `score.py` | pandas 参考实现：地点关联、incident、信号、归一化、基线、长期水平、报警、评估 |
| `plot.py` | `figures/*.png`：流量与各变体 z 的对照图 |
| `spotcheck.py` | 抽 50 条事件到 `spotcheck_sample.csv`，供人工核查 |

```bash
.venv/bin/python slice_red_sea/fetch_filter.py events
.venv/bin/python slice_red_sea/fetch_filter.py mentions
.venv/bin/python slice_red_sea/portwatch_labels.py
.venv/bin/python slice_red_sea/score.py [--config C --out DIR]
.venv/bin/python slice_red_sea/plot.py
```

环境变量 `RISK_CONFIG` 和 `RISK_DATA` 可以让同一套脚本（包括 `score.py`）处理另一份数据，实时运行和 `dataproc/run_publish.sh` 就是这样用的（见 [live/README.md](../live/README.zh.md)）。

下载框（`candidate_filter`）是预筛选，必须包住每个地点的圆圈和区域框；不满足时 `fetch_filter.py` 会拒绝运行。止于东经 32° 的下载框曾悄悄漏掉 Suez 的事件（见 [findings](../docs/findings_red_sea.zh.md)）。

输出位置（`data/` 不进 git）：
- `data/candidates/{events,mentions}/`
- `data/counts/events/`
- `data/portwatch_daily.parquet`
- `data/disruptions.csv`
- `data/results/`：`relevant_events.parquet`、`scores.parquet`、`alerts.csv`、`summary.csv`
