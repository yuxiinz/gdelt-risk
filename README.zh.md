# Global Supply Chain Risk Early-Warning Platform

[English](README.md) · 中文

用 GDELT 新闻流为港口和海运咽喉点计算**风险预警分数**，并用 IMF PortWatch 的实际流量检验分数能否提前预警。分数衡量的是"相对该地点自身历史的异常程度"（异常检测，不是预测）。

- 原始提案与最初的架构草稿：[docs/background/](docs/background/)
- 已实现的架构、规则、关键决策：[docs/design.md](docs/design.zh.md)
- 红海切片实验的结果：[docs/findings_red_sea.md](docs/findings_red_sea.zh.md)

## 当前进度（2026-12-04）

**最小端到端系统已在真实数据上跑通。** NYU Dataproc 集群下载 GDELT 并评分，再把分数历史和实时状态快照发布到 MongoDB Atlas；PC 加载这份快照后接上 GDELT 每 15 分钟的实时流，落后 GDELT 约 1 分钟。目前跑过的是两个地点：Bab el-Mandeb 海峡和苏伊士运河；平台的 10 个地点已经配置好，其中 8 个新地点的 gazetteer 还要建立。每一层都有逐点一致性测试。

```
 NYU Dataproc：批处理层                 MongoDB Atlas：交接与展示              PC：实时层
 GDELT 存档 ─▶ HDFS canonical ─▶       分数历史（按天存储的文档）◀────┐    GDELT 15 分钟流 ─▶ producer ─▶ Kafka
   Spark 评分、回测 ──发布──▶          alert、PortWatch 流量          │                               │
 PortWatch ─▶ 流量、中断标签           实时状态快照 ──加载──▶ Redis ◀─▶ scorer（Spark Streaming）◀────┘
                                              ▲                            │ 追加新的分数点
                                              └──── API + dashboard ◀──────┘（排名和 alert 推送读 Redis）
```

每种存储各有分工：HDFS 存全量原始数据，供 Spark 重新计算；Redis 存 scorer 毫秒级读写的中间状态；Atlas 存 dashboard 和交接需要的结果。详见 [docs/design.md](docs/design.zh.md)。

### 已完成

| 部分 | 状态 | 依据 |
| --- | --- | --- |
| 红海切片验证 | ✅ | 2023-08 至 2024-03：50 km 圆圈的分数比流量下降提前 21.6 天发出预警，静默期零误报；地点关联必须用 FeatureID 地名表，只用半径不够（见 [findings](docs/findings_red_sea.zh.md)） |
| 评分规则 v2 | ✅ | 只用 t 时刻之前的数据，实时与批处理才能一致 |
| Spark 批处理 `batch/score_spark.py` | ✅ | 与 pandas 参考实现逐点一致（56 万个分数点） |
| 分布式 GDELT 下载 `batch/ingest_spark.py` | ✅ | 每个分区一个文件（NYU 配额限制文件数） |
| NYU Dataproc：环境检查、2 天端到端、两个月真实数据 | ✅ | 2023-11 至 12 月：用 8 × 4 核 607 秒下载 23,424 个文件、4,400 万行；每个分数点和 alert 都与本机参考结果一致 |
| 实时链路：producer → Kafka → Spark Streaming → Redis / MongoDB | ✅ | 回放 36 天，与批处理逐点一致；两条 GDELT 流和只用英文都验证过 |
| 实时层只用英文流（`streams`） | ✅ | 不再等最多晚一小时的翻译流；案例研究中只用英文提前量不变 |
| 交接：集群 → Atlas → PC | ✅ | 2026-12-04：发布 2026-10-01 至 12-02（12,096 个文件，无缺失；504 个按天存储的分数文档；快照 0.2 MB），约 16 分钟。PC 加载快照、补跑 103 个批次后进入实时，落后 GDELT 1 分钟，每批评分约 40 ms |
| 日常运行 | ✅ | `run_live.sh resume` 重启后不需要集群就能接着跑；GDELT 跳过的文件最多拖住 10 分钟，而不是 45 分钟 |
| dashboard | ✅ | 地点排名、z、长期水平、PortWatch 流量、alert 证据；时间窗口可选 3 到 120 天、全部历史或任意日期 |
| HDFS 中的全量历史 | 🔄 下载中 | `dataproc/run_ingest.sh 2022-01-01 2026-12-03`：每月约 400 秒，共约 6.5 小时；55 GB |

### 尚未完成（按优先级）

1. **10 个地点。**
   - ✅ 已用 PortWatch 筛选全部 28 个咽喉点和 11 个港口（2022 年至今）：[docs/location_screening/](docs/location_screening/README.zh.md)。
   - ✅ 已确定（2026-12-04）：Bab el-Mandeb、Suez、Hormuz、Bosporus、Luzon Strait、Taiwan Strait、Baltimore、Panama、Malacca、Dover。地点在 `common/locations.yaml`，规则在 `common/rules.yaml`，所有配置都通过 `common/config.py` 引用它们；案例研究的结果不变。
   - 用全量历史为 8 个新地点建立 FeatureID 地名表，并核对它们暂定的坐标和半径。
2. **对全量历史评分**（2022 年至今），在集群上完成后发布到 Atlas。实测每个序列一年约 1 MB，4 条存储序列 × 10 个地点 × 5 年约 200 MB，在 512 MB 免费档以内。
3. **全量回测与指标**：
   - ✅ 评估已实现并测试（见 [design.md](docs/design.zh.md) 第 2 节）：每一次中断、召回率、预警 / 影响 / 事件精确率（GDACS）、提前量、随机 alert 与计数报道两个基线、调参（2022–2024）与检验（2025 起）时间段，以及候选规则"z ≥ 3 且长期水平 ≥ 90%"。在案例研究上它复现了已发表的提前量。
   - 等全量下载和 gazetteer 完成后在全量历史上运行：`dataproc/run_backtest.sh` 分别用两种流设置评分并评估。
   - 从逐次中断的输出按事件类型（冲突、天气、事故、缓慢发生）统计提前量。
4. **Benchmark**（见 [benchmark/](benchmark/README.zh.md)）：
   - ✅ 已实现：完整评分任务在单机与 YARN 上对比，并在 2 到 16 个 executor 上测强扩展性；另有一个以扫描为主的子任务，用 Spark（单机和集群）、Dask、Hadoop Streaming MapReduce 实现，并检查输出一致（本机已验证一致）。
   - 现在就可以运行 `dataproc/run_benchmark.sh` 的 1% 和 10%，100% 等全量下载完成后再跑。
5. **增量发布**：`run_publish.sh` 自动从上次发布的日期接着来。然后用真实数据检验：实时算出的分数应等于集群事后重算的结果，只在 GDELT 文件迟到的地方不同。
6. 可选：GKG 文章标题、embedding 与语义检索。

**已知限制**
- 等待期之后才到的 GDELT 文件，实时分数里没有；集群下一次发布时会用完整数据替换。
- 流处理的 micro-batch 中途失败并整体重跑时，部分报道计数可能被加两次（见 [stream/README.md](stream/README.zh.md)）。
- Dataproc master 的出口地址可能变化，变了要重新加入 Atlas 的 Network Access；`run_publish.sh` 会打印这个地址。

## 仓库结构

```
common/          所有路径共用：GDELT 格式与解析（gdelt.py）、评分规则（scoring.py）、
                 MongoDB 分数存储，每个序列每天一个文档（score_store.py）、
                 规则（rules.yaml）、10 个地点（locations.yaml）与配置加载（config.py）
slice_red_sea/   红海案例研究：下载与筛选、PortWatch 标签、pandas 参考实现、作图、抽样核查；
                 config.yaml 从共享地点中选用两个
batch/           Spark：下载（ingest_spark.py）、评分与回测（score_spark.py）、
                 实时状态快照与发布（bootstrap_live.py）
live/            Kafka producer、快照加载（load_snapshot.py）、运行脚本（atlas / resume / 本机）、
                 实时配置（只用英文、存 4 条序列）
stream/          Spark Structured Streaming scorer、它的 Redis / MongoDB 状态、快照格式（snapshot.py）
serving/         只读 API 与 dashboard、回放演示、MongoDB 账号检查
dataproc/        NYU Dataproc 运行手册与脚本：环境检查、冒烟测试、两个月运行、全量下载、发布到 Atlas
tests/           一致性测试
benchmark/       扩展性与引擎对比的 benchmark（Spark、Dask、Hadoop Streaming）
tools/           一次性的分析脚本与输入：PortWatch 地点筛选、GDACS 灾害下载
docs/            设计、实验结论、原始提案
```

## 复现

### 0. 环境

需要 Python 3.11（推荐 [uv](https://docs.astral.sh/uv/)）、Java 17、Docker。

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -r requirements.txt
```

### 1. 切片数据（约 15 分钟，流式下载约 10 GB，落盘约 500 MB）

```bash
.venv/bin/python slice_red_sea/fetch_filter.py events      # 2023-08-01 至 2024-03-31，只保留区域候选事件
.venv/bin/python slice_red_sea/fetch_filter.py mentions    # 提到这些事件的报道
.venv/bin/python slice_red_sea/portwatch_labels.py         # PortWatch 日度流量与中断标签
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
.venv/bin/python -m pytest tests/test_spark_matches_pandas.py tests/test_streams.py \
  tests/test_config.py tests/test_producer_wait.py -q                  # 不需要服务，约 4 分钟
docker compose up -d
.venv/bin/python -m pytest tests/ -q                                    # 加上实时 = 批处理、热启动、分数存储：约 25 分钟
RUN_NETWORK_TESTS=1 .venv/bin/python -m pytest tests/test_ingest.py -q  # 下载真实的一天，约 40 秒
```

即使 `RISK_MONGO` 指向 Atlas，测试也始终只用本机 MongoDB。

### 4. 完整系统：集群 → Atlas → PC

1. **Atlas**：建一个免费的 M0 集群和数据库用户；在 Network Access 里加入 PC 和 Dataproc master 的地址；用 `serving/check_mongo.py` 在两边各检查一次（见 [serving/README.md](serving/README.zh.md)）。
2. **集群**（见 [dataproc/README.md](dataproc/README.zh.md) 第 4 步）：`dataproc/run_publish.sh <开始> <结束>` 下载这段时间，用 `live/config_live.yaml` 评分，再把历史、alert、PortWatch 流量和实时状态快照发布到 Atlas。
3. **PC**（见 [live/README.md](live/README.zh.md)）：
   ```bash
   echo "export RISK_MONGO='mongodb+srv://USER:PASSWORD@<集群地址>/'" > .env && chmod 600 .env   # 只需一次；不会提交
   source .env && docker compose up -d
   ./live/run_live.sh atlas          # 加载快照，从快照结束处补跑，然后跟上实时流
   RISK_CONFIG=live/run/config.yaml .venv/bin/python -m uvicorn serving.api:app --port 8000    # http://localhost:8000
   ./live/run_live.sh stop           # 之后：./live/run_live.sh resume（不需要集群）
   ```

### 5. 回放演示（历史数据模拟实时流；本机 MongoDB）

```bash
docker compose up -d
./serving/run_demo.sh            # 批处理到 2023-12-10 → 快照 → scorer → 从 12-11 起每批 0.5 秒回放
env -u RISK_MONGO RISK_REDIS_PREFIX=demo: RISK_MONGO_DB=gdelt_risk_demo .venv/bin/python -m uvicorn serving.api:app --port 8000      # http://localhost:8000
./serving/run_demo.sh stop
```

回放到 2023-12-15 18:45 UTC 时，Bab el-Mandeb 发出实时 alert，证据中有红海货船被也门方向发射的导弹击中的报道，比 PortWatch 流量开始下降早约 3.5 天。

### 6. 不用集群接入真实 GDELT（本机 MongoDB）

```bash
docker compose up -d
export RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data
.venv/bin/python slice_red_sea/fetch_filter.py events        # 回填 live/config_live.yaml 中的时间段（约一个月）
.venv/bin/python slice_red_sea/fetch_filter.py mentions
.venv/bin/python common/portwatch.py
unset RISK_CONFIG RISK_DATA
./live/run_live.sh local         # 批处理 → 快照 → scorer + producer，全部在本机
env -u RISK_MONGO RISK_CONFIG=live/config_live.yaml RISK_TRAFFIC=live/data/portwatch_daily.parquet \
  .venv/bin/python -m uvicorn serving.api:app --port 8001
./live/run_live.sh stop
```

换时间段：修改 `live/config_live.yaml` 的 `period`，`start` 至少比 `end` 早 28 天。

### 7. NYU Dataproc

见 [dataproc/README.md](dataproc/README.zh.md)：环境检查 → 2 天端到端 → 两个月真实数据 → 全量历史 → 发布到 Atlas。代码通过 `git clone` 上集群。

## 数据来源

[The GDELT Project](https://www.gdeltproject.org/)、[IMF PortWatch](https://portwatch.imf.org/)。
