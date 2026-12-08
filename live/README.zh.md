# live：Kafka producer 与真实数据运行

[English](README.md) · 中文（组内沟通用；正式文档以英文版为准）

运行系统请按主 README 的「运行系统」一节（[README.zh.md](../README.zh.md)）操作；本文件说明 producer 和实时运行。

## producer.py

每个 GDELT 15 分钟批次按以下顺序发布到 Kafka 的 `<prefix>.batches`（一个分区，保证总有序）：

1. 配置项 `streams` 中每条流（英文、翻译）的 events 分块消息，每条最多 1,500 行，gzip 压缩；
2. mentions 分块消息；
3. 一条 `marker`：`{stamp, global_events, missing, streams}`。marker 中的 `streams` 与 scorer 自己的配置不一致时，scorer 会拒绝处理。

用 `--config` 传入与 scorer 相同的配置，两边才会使用同样的流（不传时默认两条流）。

| 模式 | 用途 |
| --- | --- |
| `live` | 轮询 `lastupdate.txt`，从 `--state` 中记录的最后一个批次之后**按顺序**补齐。一个批次要等所配置的流的文件都能下载才发布；超过 `--grace-minutes`（默认 45 分钟）仍缺的文件记为 missing。如果 GDELT 已经发布了更晚批次的同类文件，等待缩短为 `--skip-grace-minutes`（默认 10 分钟），一个被跳过的文件不再拖住后面所有批次 |
| `replay --start --end [--pace]` | 用 `--data` 中的历史数据发送同样格式的消息，用于演示和测试 |

## 从集群快照（Atlas）启动

Dataproc 发布到 Atlas 后，本机首次使用时将 `.env.example` 复制为 `.env`，填入 `RISK_MONGO` 连接串。发布时若用了自定义库名，也设置同一个 `RISK_MONGO_DB`，默认是 `gdelt_risk`。启动 Compose 前，在 Atlas 的 Network Access 中放行这台电脑的公网出口 IP。 [Dataproc 发布说明](../dataproc/README.zh.md)

```bash
docker compose --env-file .env --env-file compose/atlas.env up -d --build
```

`init-local` 把快照载入 Redis，并把快照配置和采集起点保存到运行卷。producer 从快照结束处补跑，scorer 把分数写入 Atlas。[Dashboard](http://localhost:8000) 从 Atlas 查询分数和 PortWatch。Atlas 模式启动应用、Kafka 和 Redis。如果之前的本地 MongoDB 容器还在运行，用 `docker compose --profile local-mongo stop mongo` 停止它。

日常停止和续跑使用同一组环境文件。

```bash
docker compose --env-file .env --env-file compose/atlas.env stop producer scorer web
docker compose --env-file .env --env-file compose/atlas.env up -d
```

`stop` 保留数据卷，`up -d` 沿用 producer 的采集位置和 scorer 的 checkpoint。续跑需要原来的 Redis 状态和 Kafka 中尚未评分的批次。

要加载新快照，或从 Redis 状态丢失、Kafka 批次缺口中恢复，先停止应用，再给新的运行设置独立的目录、Redis 前缀和 Kafka topic 前缀。

```bash
docker compose --env-file .env --env-file compose/atlas.env stop producer scorer web
mkdir -p live/run/atlas-refresh
RISK_RUN=./live/run/atlas-refresh RISK_REDIS_PREFIX=atlas-refresh: RISK_TOPIC_PREFIX=gdelt_atlas_refresh \
  docker compose --env-file .env --env-file compose/atlas.env up -d
```

之后启动该运行时，沿用上面这条带自定义前缀和目录的启动命令。

## 接入真实 GDELT（全部在本机）

```bash
docker compose --env-file compose/live.env up -d --build
```

`init-local` 把 GDELT 和 PortWatch 下载到 `live-data` 卷，并按 `config_live.yaml` 的 `period` 计算历史分数。下载中断后会沿用已完成的 GDELT 日期。若要自定义历史窗口，`start` 至少比 `end` 早 28 天。本机回填会保留配置地点的候选事件。全量历史归档使用上面的集群路径。

2026-12-03 第一次接入时观察到：
- 批次时间戳可能早于当前时间发布；
- 翻译流比英文流慢，曾整体延迟一小时以上；
- `lastupdate` 中列出的文件，下载时仍可能是 404；
- 有的文件会迟到几分钟。

因此有了"按顺序发布 + 宽限期"的规则。使用两条流时，端到端延迟（约 45 分钟）主要取决于 GDELT 翻译流，而不是本系统，所以 `config_live.yaml` 改为 `streams: [english]`（取舍见 [docs/design.md](../docs/design.zh.md) 第 4 节）；迟到的数据由每晚批处理加快照来补（见 [docs/design.md](../docs/design.zh.md) 第 4 节）。
