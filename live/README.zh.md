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

集群上运行 `dataproc/run_publish.sh` 之后（见 [dataproc/README.md](../dataproc/README.zh.md) 第 4 步）：

```bash
docker compose up -d
echo "export RISK_MONGO='mongodb+srv://USER:PASSWORD@cluster0.n27g0fr.mongodb.net/'" > .env && chmod 600 .env   # 只需一次；.env 不会提交
source .env
./live/run_live.sh atlas      # 快照 → Redis，然后 scorer（写入 Atlas）+ producer 从 T 开始补跑
RISK_CONFIG=live/run/config.yaml .venv/bin/python -m uvicorn serving.api:app --port 8000   # PortWatch 从 Atlas 读取
./live/run_live.sh stop
```

`live/load_snapshot.py` 会用快照替换 Redis 前缀下的全部内容，并把集群用的配置写到 `live/run/config.yaml`。之后 scorer 和 producer 用的周期起点（决定 bin 编号）、规则、流和序列都与集群完全一致。

**日常运行不需要集群。** 停止、重启电脑或 `docker compose down` 之后：

```bash
source .env && docker compose up -d && ./live/run_live.sh resume
```

`resume` 保留 Redis 里的实时状态（存在 Docker volume 中），从最后一个已评分的批次接着跑。producer 从 GDELT 存档补跑：关机一天约 96 批，几分钟追上。只有要换集群的新快照（补上 GDELT 迟到文件后的历史、新规则或新地点），或者 Redis 状态没了（`docker compose down -v`）时，才需要再用 `atlas`。

## 接入真实 GDELT（全部在本机）

```bash
docker compose up -d
export RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data
.venv/bin/python slice_red_sea/fetch_filter.py events && .venv/bin/python slice_red_sea/fetch_filter.py mentions
.venv/bin/python common/portwatch.py
unset RISK_CONFIG RISK_DATA
./live/run_live.sh local    # 批处理 → 快照 → scorer（每 30 秒）+ producer（每 60 秒检查一次）
./live/run_live.sh stop
```

`config_live.yaml` 中的 `period` 是用于热启动的历史区间，`start` 至少要比 `end` 早 28 天。实时配置覆盖全部 10 个地点，所以下载框是全世界：本机回填会保留所有事件（每月约 1 GB 磁盘）。超过几周的历史请走上面的集群路径。

2026-12-03 第一次接入时观察到：
- 批次时间戳可能早于当前时间发布；
- 翻译流比英文流慢，曾整体延迟一小时以上；
- `lastupdate` 中列出的文件，下载时仍可能是 404；
- 有的文件会迟到几分钟。

因此有了"按顺序发布 + 宽限期"的规则。使用两条流时，端到端延迟（约 45 分钟）主要取决于 GDELT 翻译流，而不是本系统，所以 `config_live.yaml` 改为 `streams: [english]`（取舍见 [docs/design.md](../docs/design.zh.md) 第 4 节）；迟到的数据由每晚批处理加快照来补（见 [docs/design.md](../docs/design.zh.md) 第 4 节）。
