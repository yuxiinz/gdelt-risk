# batch：Spark 批处理

[English](README.md) · 中文（组内沟通用；正式文档以英文版为准）

| 任务 | 输入 | 输出 |
| --- | --- | --- |
| `ingest_spark.py`：分布式下载 | GDELT 存档（各 executor 并行下载 15 分钟文件） | `canonical/gdelt_{events,mentions}/stream=/dt=`（每个分区一个文件）；`counts/gdelt_{events,mentions}/` |
| `score_spark.py`：评分 | canonical 层或切片候选数据；config；PortWatch disruption | `relevant_events/`、`score_15min/location_id=/`、`alerts/`、`summary/`，都放在 `rules_version=<v>/` 之下 |
| `evaluate_spark.py`：回测评估 | `score_spark.py` 的输出；PortWatch disruption；GDACS 灾害（`tools/fetch_gdacs.py`） | `metrics.csv`、`alerts.csv`、`disruptions.csv`（本地）：每种 alert 规则对比每一次中断，带基线和调参 / 检验时间段（见 [docs/design.md](../docs/design.zh.md) 第 2 节） |
| `bootstrap_live.py`：实时快照与发布 | `score_spark.py` 的输出、最近 31 天的报道、可选的 PortWatch 流量（`--traffic`） | 实时 scorer 在 `period.end` 时刻的完整状态：直接写入 Redis（`--target redis`），或作为快照存入 MongoDB 供 `live/load_snapshot.py` 加载（`--target snapshot`）；另外把配置的序列的历史（按天存储的文档）、alert 和流量写入 MongoDB（`--mongo`，默认 `$RISK_MONGO`）。所有写入都在 driver 上进行（见 [stream/README.md](../stream/README.zh.md)） |

`score_spark.py` 中，随数据量增长的步骤在 Spark SQL 里完成：事件过滤、地点关联（broadcast）、incident 链式合并（窗口函数）、报道关联、24 小时窗口展开、全球量聚合。每个序列都很小（7 年约 24.5 万个点），按序列的步骤用 `groupBy().applyInPandas()` 调用 `common/scoring.py`：基线、长期水平、报警滞回、归一化。

```bash
.venv/bin/python batch/ingest_spark.py --start 2023-12-15 --end 2023-12-15 --out /tmp/gdelt-risk
.venv/bin/python batch/score_spark.py --config slice_red_sea/config.yaml \
  --events <events> --mentions <mentions> --counts <counts> --disruptions slice_red_sea/data/disruptions.csv --out <dir>
.venv/bin/python batch/bootstrap_live.py --config <cfg> --batch-out <dir> --mentions <mentions> --counts <counts>
```

- 用 `python` 直接运行时自动使用 `local[*]`。在集群上通过 `dataproc/submit.sh` 提交（YARN，client 模式，UTC）。
- 输入只取 `period` 区间内的批次，相当于系统在区间起点冷启动。

**扩展到全量前要改的地方**：
- 地点关联现在是"每个事件 × 全部地点"的 crossJoin，56 个地点时要先按经纬度网格预筛；
- 稠密网格（地点 × 变体 × 信号 × 15 分钟）在 7 年时约 1.65 亿行，正式版只算主变体。
