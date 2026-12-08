# Global Supply Chain Risk Early-Warning Platform

[English](README.md) · 中文

用 GDELT 新闻流为港口和海运咽喉点计算**风险预警分数**，并用 IMF PortWatch 的实际流量检验分数能否提前预警。分数衡量的是"相对该地点自身历史的异常程度"（异常检测，不是预测）。

- 原始提案与最初的架构草稿：[docs/background/](docs/background/)
- 已实现的架构、规则、关键决策：[docs/design.md](docs/design.zh.md)
- 红海切片实验的结果：[docs/findings_red_sea.md](docs/findings_red_sea.zh.md)

## 运行系统

运行平台的步骤都在这一节。Remote 模式分两半，在 MongoDB Atlas 交汇：

- **集群（NYU Dataproc）**：下载 GDELT 历史，用 Spark 评分，把分数历史、alert、PortWatch 流量和实时状态快照发布到 Atlas。
- **你的电脑**：加载这份快照，接上 GDELT 每 15 分钟的实时流（producer → Kafka → Spark Streaming → Redis / Atlas）；dashboard 读取 Redis 和 Atlas。

![从数据源到 dashboard 的数据流向](docs/diagrams/data_flow.svg)

集群负责到最后一次发布为止的历史，电脑从那里接着算，所以 Atlas 里是一条连续的序列。原始 GDELT 数据不进 Atlas，电脑上也不存副本：完整归档在集群的 HDFS 里，由每天的自动 ingest 保持最新（第 3 步第 4 项）。

| 你想要 | 做法 |
| --- | --- |
| 在一台电脑上跑真实 GDELT 流 | 第 1 步，再启动 [本机 Live](#1-本机-live) |
| 演示红海案例回放 | 第 1 步，再启动 [本机 Replay](#2-本机-replay) |
| 从 Dataproc 发布的快照接上实时流 | 第 1、2 步，再启动 [Remote](#3-remote)。Atlas 缺少快照时先做第 3 步。 |

### 第 1 步：你的电脑：工具与代码

运行 Compose 只需要 Docker 和 Compose 插件。应用所需的 Python、Node 和 Java 由镜像提供。

```bash
git clone https://github.com/yuxiinz/gdelt-risk.git && cd gdelt-risk
```

如果要直接在宿主机上开发、运行测试或提交 Dataproc 任务，再安装 Python 3.11。宿主机上的 Spark 测试还需要 Java 17。 [uv 安装说明](https://docs.astral.sh/uv/)

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -r requirements.txt
```

### 第 2 步：MongoDB Atlas：你自己的账号（每人一次）

项目在 Atlas 上用一个免费的 M0 集群。接受项目邀请（从零开始的话就新建一个 M0 集群），然后在 Atlas 里：

1. **Database Access** → Add New Database User：密码认证，角色选 "Read and write to any database"。每人建自己的用户。
2. **Network Access** → Add IP Address → Add Current IP Address。换了网络要再加一次。
3. **Connect** → Drivers：复制连接串 `mongodb+srv://<用户名>:<密码>@<集群地址>/`，填上你的用户名和密码。

首次使用时，复制模板，然后把 `RISK_MONGO` 的值替换成你的连接串。根目录 `.env` 已被 Git 忽略。

```bash
cp .env.example .env
chmod 600 .env
```

### 第 3 步：集群：把历史发布到 Atlas

一个人做即可，其他人通过 Atlas 共用结果。**如果 Atlas 里已经有快照，直接启动 [Remote](#3-remote)。**

1. 打开 master 节点的终端：用 NYU Google 账号登录 https://dataproc.hpc.nyu.edu/ssh（用户名 `<NetID>_nyu_edu`）；或者在自己的终端里用登录了 NYU 账号的 gcloud：`gcloud compute ssh nyu-dataproc-m --project=hpc-dataproc-19b8 --zone=us-central1-f`。获取代码：
   ```bash
   git clone https://github.com/yuxiinz/gdelt-risk.git ~/gdelt-risk && cd ~/gdelt-risk
   ```
   之后更新用 `git pull`。第一次可以先检查集群（可选）：`dataproc/check_env.sh`，再跑 `dataproc/run_smoke.sh`（2 天数据的端到端运行，约 10 分钟）。
2. 把一段时间发布到 Atlas。`START` 至少比 `END` 早 28 天（基线预热），`END` 必须是昨天或更早（UTC）：当天的 GDELT 还不完整。HDFS 里还没有的日期会先下载。
   ```bash
   python3 -m pip install --user pymongo dnspython                 # 只需一次
   export RISK_MONGO='mongodb+srv://<用户名>:<密码>@<集群地址>/'      # 手动输入，不要存在共用的集群上（下面第 4 项除外）
   dataproc/run_publish.sh 2026-10-01 2026-12-02                   # 两个月约 16 分钟
   ```
   写入 Atlas 都从 master 节点发出。如果连不上 Atlas，把报告里打印的地址（"this node's address for Atlas Network Access"）加进 Network Access 再跑一次。报告在 `dataproc/publish_report.txt`。
3. 可选，回测和 benchmark 需要：全量历史（约 6.5 小时、55 GB；中断后重跑同一条命令会补齐缺口），然后回测：
   ```bash
   nohup env SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_ingest.sh 2022-01-01 2026-12-03 > ~/ingest.log 2>&1 &
   nohup env SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_backtest.sh 2022-01-01 2026-12-02 > ~/backtest.log 2>&1 &
   ```
4. 可选：不登录集群也能启动任务。在 master 上设置一次（一个定时轮询 Atlas 的 cron 任务，见 [dataproc/README.zh.md 第 5 步](dataproc/README.zh.md#第-5-步任务队列不登录集群也能启动任务)）之后，集群每天早上自动把前一天的 GDELT 存进 HDFS；任何人也都能在自己电脑上排队发布、回测、benchmark 或 PortWatch 更新：
   ```bash
   source .env && .venv/bin/python dataproc/cluster_tasks.py submit portwatch
   .venv/bin/python dataproc/cluster_tasks.py list
   ```

### 第 4 步：选择一种运行方式

首次可以用 Init 准备数据，再用 Run 启动服务，或直接用 Run 完成初始化和启动。启动后打开 [Dashboard](http://localhost:8000) 查看最新评分批次。切换模式前先执行 Stop。Delete 会删除当前 Compose 项目的容器和网络。Stop 和 Delete 都保留数据卷。

默认命令使用各模式的环境文件。若当前终端曾导出过自定义配置，先清理旧值。

```bash
unset RISK_RUN RISK_DATA RISK_CONFIG RISK_REDIS_PREFIX RISK_TOPIC_PREFIX \
  RISK_MONGO_DB RISK_MONGO RISK_COMPOSE_MONGO
```

#### 1. 本机 Live

跟踪 GDELT 的 15 分钟实时数据，分数写入本机 MongoDB。首次启动时，`init-local` 下载 GDELT 和 PortWatch 数据并计算历史分数，历史区间由 `live/config_live.yaml` 指定。若调整历史区间，为预热评分基线，至少覆盖 28 天，结束日期早于当前 UTC 日期。

**Init**

```bash
docker compose --env-file compose/live.env run --rm --build init-local
```

**Run**

```bash
docker compose --env-file compose/live.env up -d --build
```

**Stop**

```bash
docker compose --env-file compose/live.env stop
```

**Delete**

```bash
docker compose --env-file compose/live.env down
```

#### 2. 本机 Replay

回放红海案例，分数写入本机 MongoDB。首次启动会下载预热期和回放期的数据，耗时取决于网络速度。默认先计算截至 2023-12-10 的历史分数，再以每批 0.5 秒回放至 2024-01-15。曼德海峡告警预计在回放到 2023-12-15 18:45 UTC 时出现。回放完毕后仍可在 Dashboard 查看结果。

**Init**

```bash
docker compose --env-file compose/red-sea.env run --rm --build init-local
```

**Run**

```bash
docker compose --env-file compose/red-sea.env up -d --build
```

**Stop**

```bash
docker compose --env-file compose/red-sea.env stop
```

**Delete**

```bash
docker compose --env-file compose/red-sea.env down
```

#### 3. Remote

按第 2 步配置好根目录 `.env`，连接已发布快照的 Atlas 库。`init-local` 把快照载入本机 Redis，producer 从快照结束处补跑，再跟踪实时 GDELT。scorer 把新分数写回 Atlas。默认库名是 `gdelt_risk`，若 Dataproc 发布到了其他库，在 `.env` 里设置对应的 `RISK_MONGO_DB`。

**Init**

```bash
docker compose --env-file .env --env-file compose/atlas.env run --rm --build init-local
```

**Run**

```bash
docker compose --env-file .env --env-file compose/atlas.env up -d --build
```

**Stop**

```bash
docker compose --env-file .env --env-file compose/atlas.env stop
```

**Delete**

```bash
docker compose --env-file .env --env-file compose/atlas.env down
```

停止命令作用于本机 Compose 服务，Dataproc 定时任务独立运行。同一个 Atlas 数据库同一时间只由一台机器的实时服务写入。Atlas 的 PortWatch 数据由 Dataproc 更新，可以通过第 3 步第 4 项提交刷新任务。 [快照更新说明](live/README.zh.md#从集群快照atlas启动)

### 测试

```bash
.venv/bin/python -m pytest tests/test_spark_matches_pandas.py tests/test_streams.py \
  tests/test_config.py tests/test_producer_wait.py -q                  # 不需要服务，约 4 分钟
docker compose --profile local-mongo up -d
.venv/bin/python -m pytest tests/ -q                                    # 加上实时 = 批处理、热启动、分数存储：约 45 分钟
RUN_NETWORK_TESTS=1 .venv/bin/python -m pytest tests/test_ingest.py -q  # 下载真实的一天，约 40 秒
```

即使 `RISK_MONGO` 指向 Atlas，测试也始终只用本机 MongoDB。

### 案例研究结果（离线）

按红海案例说明下载完整区间的数据，再在宿主机上运行评分和绘图。 [红海数据准备](slice_red_sea/README.zh.md) · [案例结果](docs/findings_red_sea.zh.md)

```bash
.venv/bin/python slice_red_sea/score.py          # pandas 参考实现 → slice_red_sea/data/results/
.venv/bin/python slice_red_sea/plot.py           # → slice_red_sea/figures/
.venv/bin/python batch/score_spark.py --config slice_red_sea/config.yaml \
  --events slice_red_sea/data/candidates/events --mentions slice_red_sea/data/candidates/mentions \
  --counts slice_red_sea/data/counts/events --disruptions slice_red_sea/data/disruptions.csv \
  --out slice_red_sea/data/spark
```

各部分的细节（运行系统不需要）：[dataproc/](dataproc/README.zh.md)（集群实测、两个月运行、benchmark）、[live/](live/README.zh.md)（producer）、[stream/](stream/README.zh.md)（scorer 状态）、[serving/](serving/README.zh.md)（API 接口）。

## 当前进度（2026-12-04）

**最小端到端系统已在真实数据上跑通。** NYU Dataproc 集群下载 GDELT 并评分，再把分数历史和实时状态快照发布到 MongoDB Atlas；PC 加载这份快照后接上 GDELT 每 15 分钟的实时流，落后 GDELT 约 1 分钟。目前跑过的是两个地点：Bab el-Mandeb 海峡和苏伊士运河；平台的 10 个地点已经配置好，其中 8 个新地点的 gazetteer 还要建立。每一层都有逐点一致性测试。

![系统架构与三端 Lambda 部署图](docs/diagrams/architecture.svg)

*完整 UML 图集（类图、时序图、评分活动图、状态机）与 PlantUML 源码见 [docs/diagrams/](docs/diagrams/README.md) · [docs/design.zh.md](docs/design.zh.md)。*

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
| 日常运行 | ✅ | Compose 重启后沿用已保存的状态；GDELT 跳过的文件最多拖住 10 分钟，而不是 45 分钟 |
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
live/            Kafka producer、初始化（init_local.py）、快照加载（load_snapshot.py）、
                 实时配置（只用英文、存 4 条序列）
stream/          Spark Structured Streaming scorer、它的 Redis / MongoDB 状态、快照格式（snapshot.py）
serving/         只读 API 与 dashboard、回放演示、MongoDB 账号检查
dataproc/        NYU Dataproc 运行手册与脚本：环境检查、冒烟测试、两个月运行、全量下载、发布到 Atlas
tests/           一致性测试
benchmark/       扩展性与引擎对比的 benchmark（Spark、Dask、Hadoop Streaming）
tools/           一次性的分析脚本与输入：PortWatch 地点筛选、GDACS 灾害下载
docs/            设计、实验结论、原始提案
```

## 数据来源

[The GDELT Project](https://www.gdeltproject.org/)、[IMF PortWatch](https://portwatch.imf.org/)。
