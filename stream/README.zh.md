# stream：实时 scorer

[English](README.md) · 中文（组内沟通用；正式文档以英文版为准）

`scorer.py` 是一个 Spark Structured Streaming 任务，订阅 Kafka 的 `<prefix>.batches`（一个分区）。每个 micro-batch 的处理过程：

1. Spark 解析消息，用与批处理相同的 `prepare_events`、`assign_locations` 处理事件；
2. 只保留已登记事件的报道；
3. driver 把结果按 GDELT 时间戳顺序交给 `state.py` 的 `LiveState`；
4. 收到某批次的 marker 后，对该批次评分。所有决策都调用 `common/scoring.py`。

```bash
.venv/bin/python stream/scorer.py --config <cfg> [--once] [--trigger-seconds 30] \
  [--topic-prefix gdelt] [--redis redis://...] [--redis-prefix risk:] [--mongo mongodb://...] [--mongo-db gdelt_risk]
```

`--once` 处理完 Kafka 中已有的数据就退出，测试时用这个模式。

**状态**（`state.py`）

| 内容 | 存储 |
| --- | --- |
| 事件登记表、incident 链式状态、(单位, URL) 最后出现的分箱、每个分箱的新报道计数和活跃事件、全球事件量、报警滞回状态、当前排名 `rank:*` 和 `current:*`、alert 推送频道 | Redis（键带前缀） |
| `scores_day`（每个序列每天一个文档、96 个时间格，见 `common/score_store.py`）、`alerts`（带证据，id 确定）、`batches`（处理耗时与延迟） | MongoDB（`--mongo`，默认 `$RISK_MONGO`） |

- 所有过期判断都用**分箱号**（逻辑时间），因此回放与实时运行行为相同；Redis TTL 只用于垃圾回收。
- 如果存在 `bootstrap_until`（由 `batch/bootstrap_live.py` 写入），该时刻及之前的数据一律跳过。
- 数据块在处理完成后才标记为已处理。

**已知限制**：一个 micro-batch 中途失败后整体重跑时，部分新报道计数可能被重复累加。彻底解决需要把每个批次的 Redis 写入放进一个事务。

[Compose 的本地实时、Atlas 实时和红海回放模式](../docs/design.zh.md#6-云上部署日常运行与团队协作)会启动各自的 scorer。用同一份环境配置执行 `up -d`，从已有的 Spark checkpoint 续跑。

性能：回放测试中每个 15 分钟批次评分的中位数为 41 ms，p95 为 83 ms；接真实数据流、写 Atlas 时约 40 ms。设计决策和发现的问题见 [docs/design.md](../docs/design.zh.md)。
