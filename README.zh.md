# Global Supply Chain Risk Early-Warning Platform

[English](README.md) · 中文（组内沟通用；正式文档以英文版为准）

用 GDELT 新闻流为港口和海运咽喉点计算**风险预警分数**，并用 IMF PortWatch 的实际流量检验分数能否提前预警。分数衡量的是"相对该地点自身历史的异常程度"（异常检测，不是预测）。NYU 大数据课程期末项目。

- 原始提案与最初的架构草稿：[docs/background/](docs/background/)
- 已实现的架构、规则、关键决策：[docs/design.md](docs/design.zh.md)
- 红海切片实验的结果：[docs/findings_red_sea.md](docs/findings_red_sea.zh.md)

## 当前进度（2026-12-03）

目前只有两个地点（Bab el-Mandeb 海峡、苏伊士运河），但每一层都已用真实数据跑通，并有逐点一致性测试。

| 部分 | 状态 | 说明 |
| --- | --- | --- |
| 红海切片验证 | ✅ | 2023-08 至 2024-03：分数比流量下降提前 21.6 天（50 km 圆，平静期零误报）；地点关联必须用 FeatureID 地名表 |
| 评分规则 v2 | ✅ | 只用 t 时刻之前的数据，实时与批处理才能一致 |
| Spark 批处理 `batch/score_spark.py` | ✅ | 与 pandas 参考实现逐点一致（56 万个分数点） |
| 分布式 GDELT 下载 `batch/ingest_spark.py` | ✅ | 每个分区一个文件；结果与切片数据一致 |
| 实时链路：producer → Kafka → Spark Streaming → Redis / MongoDB | ✅ | 回放 36 天，与批处理逐点一致；每批评分约 50 ms |
| 热启动（批处理快照 → 实时续跑） | ✅ | 与一次批处理全量结果逐点一致 |
| dashboard（FastAPI + SSE 推送） | ✅ | 地点排名、z、长期水平、PortWatch 对照、alert 证据 |
| 接入真实 GDELT 实时数据 | ✅ | 2026-12-03 运行；处理了翻译流延迟和迟到文件 |
| NYU Dataproc：环境检查、2 天端到端 | ✅ | YARN 与 local 模式结果逐点一致 |
| NYU Dataproc：两个月真实数据 | ✅ | `run_month.sh 2023-11-01 2023-12-31`：用 8 × 4 核 607 秒下载 23,424 个文件、4,400 万行；每个分数点和 alert 都与本机 pandas 参考结果一致 |
| 实时层只用英文流（`streams`） | ✅ | 实时配置不再等翻译流；案例研究中只用英文提前量不变 |
| 交接：集群 → MongoDB Atlas → PC | 🔄 | `dataproc/run_publish.sh` 与 `./live/run_live.sh atlas` 已写好并在本机测试通过（快照路径与直接写入的 Redis 状态完全相同）；尚未实际运行。PC 和 Dataproc master 都能连上 Atlas |

**待做**（按优先级）：

1. 地点表扩展到 50 个港口加 6 个海峡（每个地点带 FeatureID 白名单）；规则和地点从切片配置拆到 `common/`。
2. 在 Dataproc 上导入全量历史（2019 年至今约 87 GB，配额 500 GB、30 万个文件）。
3. 全量回测与指标：event precision（GDACS、PortWatch disruption events）、impact precision、recall、按事件类型的 lead time；随机报警和朴素计数两个对照组；候选规则"z 加长期水平"用留出期验证。
4. 基准测试：1%、10%、100% 数据量，单机与集群，Spark 与 MapReduce 与 Dask。
5. 实际运行交接：集群把最近两个月发布到 Atlas，PC 接着实时运行（即完整的端到端 MVP）。
6. 每晚批处理加快照的自动化，用来补上迟到的 GDELT 文件。
7. 可选：GKG 标题、embedding、语义搜索。

## 仓库结构

```
common/          三条路径共用：GDELT 文件格式与解析（gdelt.py）、评分规则（scoring.py）
slice_red_sea/   红海切片：下载与筛选、PortWatch 标签、pandas 参考实现、作图、抽查；config.yaml 是当前的规则与地点
batch/           Spark：评分（score_spark.py）、分布式下载（ingest_spark.py）、实时快照（bootstrap_live.py）
live/            Kafka producer（实时模式与回放模式）、接真实数据的运行脚本
stream/          Spark Structured Streaming scorer 与 Redis/MongoDB 状态
serving/         只读 API 与 dashboard、回放演示脚本、MongoDB 账号检查
dataproc/        NYU Dataproc 运行手册与脚本
tests/           一致性测试
docs/            设计、实验结果、原始提案
```

## 复现

### 0. 环境

需要 Python 3.11（推荐用 [uv](https://docs.astral.sh/uv/)）、Java 17、Docker。

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -r requirements.txt
```

### 1. 切片数据（约 15 分钟，流式下载约 10 GB，落盘约 470 MB）

```bash
.venv/bin/python slice_red_sea/fetch_filter.py events      # 2023-08-01 至 2024-03-31，只保留区域候选事件
.venv/bin/python slice_red_sea/fetch_filter.py mentions    # 这些事件的报道
.venv/bin/python slice_red_sea/portwatch_labels.py         # PortWatch 日流量与 disruption 标签
```

### 2. 批处理结果

```bash
.venv/bin/python slice_red_sea/score.py          # pandas 参考实现 → slice_red_sea/data/results/
.venv/bin/python slice_red_sea/plot.py           # → slice_red_sea/figures/
.venv/bin/python batch/score_spark.py --config slice_red_sea/config.yaml \
  --events slice_red_sea/data/candidates/events --mentions slice_red_sea/data/candidates/mentions \
  --counts slice_red_sea/data/counts/events --disruptions slice_red_sea/data/disruptions.csv \
  --out slice_red_sea/data/spark
```

### 3. 测试

```bash
.venv/bin/python -m pytest tests/test_spark_matches_pandas.py -q        # Spark 与 pandas，约 1.5 分钟
docker compose up -d
.venv/bin/python -m pytest tests/ -q                                    # 再加实时与批处理、热启动，约 13 分钟
RUN_NETWORK_TESTS=1 .venv/bin/python -m pytest tests/test_ingest.py -q  # 下载一天真实数据，约 40 秒
```

### 4. 回放演示（历史数据模拟实时流）

```bash
docker compose up -d
./serving/run_demo.sh            # 批处理到 2023-12-10 → 快照 → scorer → 从 12-11 起每批 0.5 秒回放
.venv/bin/python -m uvicorn serving.api:app --port 8000      # http://localhost:8000
./serving/run_demo.sh stop
```

回放到 2023-12-15 18:45 时，Bab el-Mandeb 产生实时 alert，证据包括"货船在红海被也门发射的弹体击中"等报道，比 PortWatch 流量下降早约 3.5 天。

### 5. 接入真实 GDELT 实时数据

```bash
docker compose up -d
export RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data
.venv/bin/python slice_red_sea/fetch_filter.py events        # 回填 live/config_live.yaml 中的区间（约 1 个月）
.venv/bin/python slice_red_sea/fetch_filter.py mentions
.venv/bin/python slice_red_sea/portwatch_labels.py
unset RISK_CONFIG RISK_DATA
./live/run_live.sh               # 批处理 → 快照 → scorer + producer（每 60 秒检查一次 GDELT）
RISK_CONFIG=live/config_live.yaml RISK_TRAFFIC=live/data/portwatch_daily.parquet \
  .venv/bin/python -m uvicorn serving.api:app --port 8001
./live/run_live.sh stop
```

换一个时间段时，修改 `live/config_live.yaml` 的 `period`，`start` 至少要比 `end` 早 28 天。

### 6. NYU Dataproc

见 [dataproc/README.md](dataproc/README.zh.md)：环境检查 → 2 天端到端 → 两个月真实数据 → 发布到 Atlas。代码通过 `git clone` 上集群。

## 数据来源

[The GDELT Project](https://www.gdeltproject.org/)、[IMF PortWatch](https://portwatch.imf.org/)。
