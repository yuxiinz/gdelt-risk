# 设计与关键决策

[English](design.md) · 中文（组内沟通用；正式文档以英文版为准）

本文描述**已经实现的系统**，以及每个决定背后的原因。原始提案和最初的架构草稿见 [background/](background/)。

## 1. 架构

系统分布在三个地方，各自只存自己需要的东西。

![系统架构与三端 Lambda 部署图](diagrams/architecture.svg)

*PlantUML 源码：[architecture.puml](diagrams/architecture.puml) · 完整 UML 图集：[docs/diagrams/](diagrams/README.md)。*

同一个系统按数据流向画，从数据源到 dashboard：

![从数据源到 dashboard 的数据流向](diagrams/data_flow.svg)

| 原设计中的 pipeline | 实现 |
| --- | --- |
| P1 实时监测与报警 | `live/producer.py` → Kafka → `stream/scorer.py` → Redis（状态、排名、alert 推送）与 MongoDB（历史）→ `serving/api.py`。需要本地归档时可独立运行 `live/archiver.py`，将 Kafka 批次保存为 canonical Parquet。 |
| P2 历史数据与基线 | `batch/ingest_spark.py`（存档）、`batch/score_spark.py`（分数、基线）、`batch/bootstrap_live.py`（经 Atlas 交给实时层的快照和历史） |
| P3 回测与评估 | `batch/score_spark.py` 一次批处理算出全部历史分数，再与 PortWatch disruption 匹配。只要规则只用 t 时刻之前的数据，这与逐条回放等价，而且快几个数量级 |

三条路径（pandas 参考实现、Spark 批处理、实时 scorer）共用同一份规则代码 `common/scoring.py`，由 `tests/` 保证逐点一致（见第 5 节）。

### 核心类与模块依赖关系（UML 类图）

![核心类与模块依赖图](diagrams/uml_classes.svg)

*PlantUML 源码：[uml_classes.puml](diagrams/uml_classes.puml)*

### 运行时序（集群交接、15 分钟实时循环与历史新闻追溯）

![运行时序图](diagrams/uml_sequence_live.svg)

*PlantUML 源码：[uml_sequence_live.puml](diagrams/uml_sequence_live.puml)*

## 2. 评分规则（v2）

规则在 `common/rules.yaml`，地点在 `common/locations.yaml`。各个运行配置（案例研究的 `slice_red_sea/config.yaml`、实时运行的 `live/config_live.yaml`，或脚本生成的配置）通过 `rules_file` / `locations_file` 引用它们，并可以用 `location_ids` 选择地点；`common/config.py` 负责解析引用，脚本生成的配置写出时已经解析好。规则按 `rules.version` 管理版本。输出按 `rules_version=` 分区，不同版本的结果可以并存。另有两个配置项只选择输入和输出、不改变规则：`streams`（用哪些 GDELT 流，见第 4 节）和 `series`（哪些变体 × 信号组合在实时层计算并存入 MongoDB，见第 6 节）。

1. **事件筛选**：CAMEO 根类别 13、14、15、17、18、19、20，各有严重度权重（例如 20 为 1.0，13 为 0.3；143 罢工为 0.7，191 封锁为 1.0）。去掉 GDELT 事件日期比入库早 7 天以上的事件。
2. **地点关联**，四种方式并行计算，便于比较：
   - circle：50 km 半径，城市级编码；
   - gazetteer：circle 加上 FeatureID 白名单，**这是主变体**；
   - region：区域方框；
   - region + country：方框加上国家级编码。
3. **incident**：同一地点、同一 CAMEO 根类别、同一 actor 对，相邻事件间隔不超过 6 小时，合并为一个 incident。**权重取 incident 第一个事件的权重。**
4. **报道计数**：(incident, URL) 第一次出现时算一篇新报道；同一 URL 超过 30 天未出现后再次出现，也算新报道。只统计已登记、且入库不超过 30 天的事件的报道。可用时间取报道所在的 15 分钟批次。
5. **信号**：`S(t) = Σ s_i · ln(1 + n_i(t))`，n_i(t) 为过去 24 小时内的新报道数。另外计算 event 加权和只数 URL 两种信号作对照。
6. **归一化**：`S_norm = S / factor`。factor 等于过去 24 小时全球事件量除以"前 28 天滚动值的中位数"（每天更新），下限 0.25。
7. **基线**：每天 00:00 UTC，用前 28 天（不含最近 24 小时）的 `S_norm` 计算中位数和 1.4826 × MAD，σ 的下限为 ln 2。`z = (S_norm − μ) / σ`。
8. **长期水平** `level_pct`：当前值在全部更早历史中的百分位。风险持续时不会像 z 那样回落。
9. **报警**：z ≥ 3、且窗口内至少 2 个事件时触发；z 回落到 2 以下才重新武装（滞回）。
10. **中断标签**：PortWatch 日流量的 3 日均值低于"前 8 周同一星期几"基线的 75%，连续至少 3 天，算一次 disruption；间隔不超过 7 天的两段合并。港口的每日靠港次数数值小，改用 7 日均值、60%、5 天。
11. **回测评估**（`common/evaluation.py`，由 `batch/evaluate_spark.py` 运行）：对每个地点、变体、信号、alert 规则、时间段和窗口 W（14 天和 30 天）：
    - 如果在一次中断开始前 W 天到开始后 1 天之间有 alert，这次中断算**被预警**；由此得到召回率和提前量（最早和最近的 alert）；
    - 每条 alert 只归为一类：**lead**（W 天内有中断开始）、**during**（落在中断期间）、**hazard**（地点附近的 GDACS 自然灾害，灾害前 2 天到结束后 3 天）、**false**；
    - 三种精确率：预警（lead）、影响（lead + during）、事件（lead + during + hazard）；以及每 30 天的误报数；
    - **基线**：相同数量、随机时间的 alert（200 次试验的平均），以及单纯计数报道的信号；
    - **时间段**：2022–2024 年调参，2025 年起检验。各种 alert 规则（实时规则，以及"z ≥ 3 且长期水平 ≥ 90%"等候选规则，后者是共享 alert 步骤的一个可选条件）从存储的分数重新生成 alert，在两个时间段上比较；
    - 结果既按地点给出，也汇总所有地点（location 为 "ALL"）。

    案例研究的 summary（`summary.csv`：第一次中断的提前量、运行配置 `quiet_until` 之前的 alert 数）保留，便于和之前对照。

v0 → v1 → v2 的演变和原因见 [findings_red_sea.md](findings_red_sea.zh.md#规则演变)。v2 的要点是：**每个定义都只能用 t 时刻之前的数据**。v1 中有三处会用到之后的数据：全期间中位数、incident 最大权重、无限期的 URL 去重。实时系统不可能复现这样的结果。

### v2 因果评分流水线与状态机（UML 活动图 & 状态图）

![因果评分流水线与回测评估活动图](diagrams/uml_scoring_activity.svg)

*PlantUML 源码：[uml_scoring_activity.puml](diagrams/uml_scoring_activity.puml)*

![关键运行状态机：报警滞回、Producer 等待与幂等控制](diagrams/uml_state_machines.svg)

*PlantUML 源码：[uml_state_machines.puml](diagrams/uml_state_machines.puml)*

## 3. 存储：每一种都对应具体的读取方

| 存储 | 内容 | 谁读、为什么需要它 |
| --- | --- | --- |
| HDFS（Parquet） | canonical Events/Mentions（按 `stream=`、`dt=` 分区，每个分区一个文件）；`relevant_events`、`score_15min`、`alerts` | Spark 全量扫描：回测、基线、基准测试。数据量超过单机。原始 zip 不存，GDELT 本身就是永久存档 |
| Kafka | 一个 topic、一个分区，消息分 `events`、`mentions`、`marker` 三种 | 多个消费者解耦；消费者失败后从 offset 续读；可以回放 |
| Redis | 事件登记表、incident 链式状态、(单位, URL) 最后出现时间、每个分箱的计数、全球量、报警状态、当前排名；pub/sub 推送 alert | scorer 每批需要几千次毫秒级读写；可以从批处理快照重建，丢失不怕 |
| MongoDB（Atlas） | 分数历史，每个序列每天一个文档（`scores_day`，96 个时间格：`S_norm`、`level_pct`、`n_events`，加当天的 `mu` / `sigma`；z 由此计算）、alert 和证据、PortWatch 日度流量、批次日志、最新的实时状态快照、集群任务队列（`cluster_tasks`、`cluster_runner`） | 实时基线和长期水平需要各序列的历史（增量读取，每次只读新的一天）；dashboard 按地点和时间范围查询；alert 是嵌套文档；快照把集群的状态带给实时机器；外面连不进集群，任务队列让集群自己来取任务 |

不存的数据：历史 raw zip、MongoDB 中的原始事件（与 HDFS 重复，也没有人查询）、全量 GKG（尚未使用）。

## 4. 实现过程中发现的问题与对应设计

| 问题 | 怎么发现的 | 设计 |
| --- | --- | --- |
| 三个 Kafka topic 之间没有顺序保证：Spark 按积压量分配每个 micro-batch 的读取额度，会先读到批次 t 的报道和 marker，后读到它的事件 | 实时等于批处理测试中有 13,864 处不一致 | 一个 topic、一个分区，总有序；收到 marker 才评分 |
| PySpark 的 `collect()` 按**本机时区**转换 timestamp，无视 Spark 会话时区，事件被提前 5 小时登记 | 同一测试中有 2,178 处不一致 | 时间以 epoch 秒或 UTC 字符串离开 Spark；`dataproc/submit.sh` 强制所有节点使用 UTC |
| 批处理规则会用到之后的数据（见第 2 节） | 设计实时链路时逐条核对 | 规则 v2 |
| 处理失败重跑时会丢数据：Kafka chunk 先标记为已处理、后处理 | 冒烟测试中的一次失败 | 处理完成后才标记 |
| 真实 GDELT 数据：批次时间戳可能早于当前时间发布；翻译流常常延迟一小时以上；`lastupdate` 中列出的文件下载仍是 404；有的文件迟到几分钟 | 第一次接入真实数据（2026-12-03） | producer 严格按顺序发布，等所配置的流的文件都到齐；超过 45 分钟宽限期仍缺的文件记为 missing。2026-12-04 GDELT 连续跳过了 3 个英文事件文件，后面每个批次都被拖住 45 分钟，所以改为：GDELT 已经发布了更晚批次的同类文件时，只等 10 分钟 |
| NYU HDFS 配额除了 500 GB 空间，还限制**文件数 30 万个** | Dataproc 环境检查 | 每个"流 × 日期"分区只写一个文件，8 年约 2.3 万个 |
| NYU Dataproc 默认用 cluster 部署模式，每个任务只有 2 × 1 核 × 2 GB | 同上 | `submit.sh` 改用 client 模式，默认 4 × 2 核 × 4 GB，可以调整 |
| 案例研究的下载框止于东经 32°，但 Suez 的 90 km 圆圈延伸到东经 31.4°，参考结果悄悄少了 90 条 Suez 事件 | 第一次两个月的集群运行读取未经筛选的全量数据，与参考结果不一致 | 下载框放宽到东经 31–52°；`fetch_filter.check_candidate_box` 拒绝没有包住所有圆圈和区域框的下载框；案例研究重新下载（Suez 对照组静默期误报 9 → 8，Bab el-Mandeb 不变） |
| GDELT 在约 2025-06-14 17:00 到 2025-07-02 02:30 UTC 之间没有发布任何文件；这段时间分数为 0，之后 28 天的基线里也还含着这些 0 | 全量下载：1,798 天中有 17 天没有数据，上游每个文件都是 404 | 这些日期记录在 counts 表中、不再重试。评估时排除中断期加 28 天（`evaluation.exclude_periods`）：其中的 alert、预警窗口与之重叠的中断、误报率中的天数、随机基线中的时间都不计 |
| Dataproc executor 的地址随自动扩缩容变化，Atlas 白名单跟不上 | 设计交接时 | 所有写入 Atlas 的操作都在 driver（即 master 节点）上执行 |

**延迟与完整性的取舍**：宽限期短，分数及时，但会漏掉迟到的翻译文件；宽限期长，数据完整，但 dashboard 会落后。有两个手段：
- **配置项 `streams`** 决定所有组件（批处理、快照、producer、实时 scorer）使用哪些 GDELT 流。设为 `[english]` 时实时层不再等翻译流，GDELT 发布后几分钟内就能打分，而不是最多晚一小时。代价是失去非英语报道：案例研究中约占 Bab el-Mandeb 相关事件的 25%、Suez 的 50%。在这个案例里只用英文时提前量不变（circle 21.6 天，gazetteer 28.9 对 28.8 天），Bab el-Mandeb 的静默期误报最多相差一次。实时配置只用英文；案例研究保留两条流，全量回测会逐个地点比较两者。marker 带上 producer 使用的流，scorer 发现不一致会拒绝处理，因为归一化用的全球事件量取决于它。
- **lambda 架构**：实时层给出及时但可能不完整的分数；批处理层基于完整存档重算并重新发布，同一天的文档会替换实时写入的版本，新的快照会刷新实时状态。在共享的课程集群上，这一步按需手动运行，而不是每晚定时。

## 5. 一致性保证（`tests/`）

| 测试 | 保证什么 | 运行条件 |
| --- | --- | --- |
| `test_spark_matches_pandas.py`（5 项） | Spark 批处理与 pandas 参考实现逐点一致：地点关联、incident 分组、56 万个分数点、alert、summary | 切片数据 |
| `test_live_matches_batch.py`（3 项 × 2 种流设置） | 回放 36 天、3,456 个批次，经过 Kafka、Streaming、Redis、MongoDB，结果与批处理逐点一致；两条流和只用英文各跑一遍 | Docker 服务 |
| `test_warm_start.py`（5 项 × 全部序列 / 实时子集） | "批处理到 12-05 + 快照 + 实时续跑"等于一次批处理跑完，同时验证规则只用 t 时刻之前的数据；存入 MongoDB、再由 `load_snapshot.py` 回放的快照，与直接写入的 Redis 内容完全相同；只存配置的序列 | Docker 服务 |
| `test_producer_wait.py`（4 项） | 实时 producer 何时发出缺文件的批次：齐了立即发；GDELT 已经往前走时等 10 分钟；否则等 45 分钟 | 无（模拟 GDELT） |
| `test_evaluation.py`（8 项） | 用手工构造的输入检验回测定义：alert 分类及优先级、提前量、没有 alert 的序列的召回率、随机基线处于偶然水平、时间段与预热期、GDACS 半径与等级、候选规则等待长期水平、可配置的静默期 | 无 |
| `test_score_store.py`（3 项） | 按天存储的文档读回的值与写入完全一致，包括批处理发布和跨午夜的实时 15 分钟更新 | 本地 MongoDB |
| `test_ingest.py`（3 项） | 分布式下载与切片读取的文件、行数相同；用全量 canonical 数据评分，与用切片候选数据评分逐点一致 | `RUN_NETWORK_TESTS=1` |
| `test_streams.py`（3 项） | `streams: [english]` 时 pandas 与 Spark 仍逐点一致，且只用英文时的输入严格是两条流输入的子集；`test_live_matches_batch.py` 对两种设置各跑一遍 | 切片数据 |
| `test_config.py`（3 项） | 案例研究的下载框包含所有地点的圆圈和区域框（止于东经 32° 的框曾悄悄漏掉 Suez 事件，由集群运行发现） | — |

在 NYU Dataproc 上，`dataproc/run_smoke.sh` 用同样的比较方法验证 YARN 与 local 模式结果一致。

## 6. 云上部署、日常运行与团队协作

**部署**：批处理层（HDFS 存档、评分、回测、benchmark）在 Dataproc 上。实时层不放在课程集群上：
- 集群上没有 Kafka；
- 常驻的流处理任务会长期占用共享的 executor；
- master 是全课程共用的登录节点：在上面日夜运行 JVM 流处理和 Kafka，会挤占大家 Spark driver 的内存和 CPU。

（早先版本还写了"浏览器 SSH 关闭后进程会结束"。2026-12-07 实测并非如此：用 `nohup` 启动的进程在退出登录后继续运行，也允许使用 `crontab`。这使下面的任务队列成为可能，但不改变实时层放在哪里。）

实时层放在 PC（或小型云虚拟机）上，只需在要打分时开机：重启后 producer 会从 GDELT 存档按顺序补齐。

**用环境文件选择 Compose 运行模式。**

| 模式 | 历史来源 | 启动命令 |
| --- | --- | --- |
| 本地实时 | 首次启动下载到 `live-data` 卷的 GDELT 和 PortWatch | `docker compose --env-file compose/live.env up -d --build` |
| 红海回放 | 首次启动下载到 `red-sea-data` 卷的案例历史和回放数据 | `docker compose --env-file compose/red-sea.env up -d --build` |
| Atlas 实时 | Dataproc 发布到 Atlas 的历史分数和快照 | `docker compose --env-file .env --env-file compose/atlas.env up -d --build` |

本地实时和红海回放的 `init-local` 先下载 GDELT 和 PortWatch，再计算历史分数并写入本地 MongoDB 和 Redis。重复启动会沿用已下载的 GDELT 日期。使用预先准备好的目录时，可用 `RISK_DATA=./live/data RISK_PREPARE_DATA=0` 指定路径并跳过下载。Atlas 模式读取 `.env` 的 `RISK_MONGO`，把 Dataproc 已发布的快照载入 Redis，并使用快照附带的配置和采集起点。若发布时使用自定义库名，也在 `.env` 里设置相同的 `RISK_MONGO_DB`。初始化完成后启动 producer、scorer 和 [Dashboard](http://localhost:8000)。红海 producer 播到设定日期后退出，scorer 和 Dashboard 继续提供结果。

同一个 Compose 项目一次启动一种模式。切换时改用对应的环境文件，Compose 会重建应用容器。三个模式分别保留 Kafka topic、Redis 前缀和运行卷。Atlas 模式直接连接云端。若从本地模式切换，手动执行 `docker compose --profile local-mongo stop mongo` 停止旧的 MongoDB 容器，数据卷会保留。用当前启动命令中的 `--env-file` 参数执行 `logs -f init-local scorer` 查看进度。单独启动基础服务时，`docker compose up -d` 启动 Kafka 和 Redis，加上 `--profile local-mongo` 可同时启动本地 MongoDB。

**停止与续跑。** 保留同一组 `--env-file` 参数和运行配置。执行 `stop producer scorer web` 后，数据卷仍在。再次执行 `up -d` 时，producer 沿用采集位置，scorer 沿用 Spark checkpoint。续跑需要原来的 Redis 状态和 Kafka 中尚未评分的批次。如果状态丢失或 Kafka 出现批次缺口，恢复匹配的状态，或用新的运行配置重新初始化。Atlas 模式的重新初始化步骤见[快照启动说明](../live/README.zh.md#从集群快照atlas启动)。

红海参数包括 `RISK_HISTORY_END`（预设 2023-12-10）、`RISK_REPLAY_END`（预设 2024-01-15）和 `RISK_REPLAY_PACE`（预设每批 0.5 秒）。要从头回放，用新的运行目录、Kafka topic 前缀、Redis 前缀和本地 MongoDB 库名。对应变量是 `RISK_RUN`、`RISK_TOPIC_PREFIX`、`RISK_REDIS_PREFIX` 和 `RISK_MONGO_DB`。shell 里已导出的变量优先于环境文件，切换模式前清理上一轮的临时覆盖。

**自定义挂载。** `RISK_RUN` 或 `RISK_DATA` 指向宿主机目录时，用带 `./` 的相对路径或绝对路径。镜像默认使用 UID 和 GID 1000。挂载目录属于其他用户时，构建前设置 `RISK_UID="$(id -u)" RISK_GID="$(id -g)"`。如果 8000 端口已被占用，将 `RISK_WEB_PORT` 设为空闲端口。 [Atlas 快照更新说明](../live/README.zh.md#从集群快照atlas启动)

**通过 MongoDB Atlas 交接（2026-12-03 实现，2026-12-04 首次实际运行）**：集群连不到 PC，PC 也读不到 HDFS，所以两边在一个双方都能访问的 Atlas M0 集群（512 MB）里交接（架构图见第 1 节）。
- **集群只从 driver（master 节点）写入**，Atlas 的 Network Access 里只需一个集群地址，不用管不断变化的 executor 地址。几百 MB 的数据量，单点写入足够。
- **批处理覆盖实时**：分数文档以"序列 + 日期"为键，alert 以"序列 + 时间"为键。实时写入的文档标记为 `source: live`，之后发布同一天时会用完整数据（含迟到的 GDELT 文件）替换。
- **截至 T 的快照**（`stream/snapshot.py`）：`bootstrap_live.py --target snapshot` 把它对 Redis 的写入记录为操作序列，连同所用配置压缩存入 Atlas。只保留最新一份：先写新分块，再切换指针，最后删除旧分块。PC 上的 `live/load_snapshot.py` 把这些操作回放进 Redis，并写出该配置给 scorer 和 producer 使用，二者从 T 开始补跑。热启动测试检验：快照路径得到的 Redis 内容与直接写入完全相同，且从它续跑的结果等于一次完整的批处理。
- **配置的序列**（配置项 `series`）：实时配置每个地点存 4 条序列（gazetteer × 3 种信号、circle × incident）；批处理仍把全部 12 条算进 HDFS。
- **PortWatch** 在能上网的 master 上拉取：中断标签用于评估，日度流量写进 Atlas 给 dashboard。
- **课程的 MongoDB 账号用不了**：它的主机名只在课程 JupyterHub 内部能解析，PC 和集群都连不上。

**任务队列：不登录也能启动集群任务（2026-12-07；2026-12-08 在集群上实测通过）**：外面连不进 master，但 master 能主动连出去，所以把任务排在 Atlas 里，由集群自己来取（`common/tasks.py`）。
- **每天自动 ingest**：每天 UTC 01:00 之后，runner 自己排一个最近 7 天的 `ingest`（id 为 `daily-ingest-<日期>`，所以每天只排一次）；只下载 HDFS 里还没有的日期。完整的原始归档因此只在 HDFS，电脑上不存。
- master 上的 cron 任务（`dataproc/task_runner.py`，每 5 分钟一次，用 `flock` 保证只有一个在跑）用一次原子的 `find_one_and_update` 领取 `cluster_tasks` 里最早的待办任务，运行对应的 `dataproc/` 脚本：`check`、`portwatch`（只更新 PortWatch 流量，`dataproc/refresh_portwatch.py`）、`ingest`、`publish`、`backtest`、`benchmark`。
- **固定菜单，不是远程执行命令**：任务类型决定运行哪个脚本；日期和设置必须符合固定格式，排队时检查一次、在集群上再检查一次；不经过 shell。能写 Atlas 的人只能启动这几种任务，别的都不行。
- **能看出是否正常运行**：runner 每次轮询都记录在 `cluster_runner` 里，运行中的任务每分钟发一次心跳；15 分钟没有心跳的任务标记为失败；运行中的任务可以取消；每个任务的日志末尾存在任务记录里。轮询时间过旧，说明 cron 停了，或者出口地址变了、被 Atlas 拒绝。
- Dataproc 的任务接口本是托管的替代方案，但学生账号没有权限（`PERMISSION_DENIED`）；另找一台常开的机器通过 SSH 登录集群，则要在那台机器上存 NYU 登录凭据。任务队列两者都不需要，唯一的代价是 Atlas 连接字符串要存在 master 上一个只有本人能读的文件里。

**首次实际运行（2026-12-04）**：
- `run_publish.sh 2026-10-01 2026-12-02` 约 16 分钟：下载 524 秒（12,096 个文件，无缺失），评分 231 秒，发布 193 秒。共发布 504 个按天存储的分数文档、25 条 alert，以及 7,448 条操作的快照（压缩后 0.2 MB）。
- PC 加载快照、补跑 103 个批次后进入实时，落后 GDELT 约 1 分钟，每批评分约 40 ms。
- 交界处曲线连续，文档来源在 T 处从 `batch` 切换为 `live`。

**日常运行**

| 什么时候 | 命令 | 在哪里 |
| --- | --- | --- |
| 只需一次：把全量历史下载进 HDFS（与地点、规则无关） | `dataproc/run_ingest.sh 2022-01-01 <昨天>` | 集群 |
| 第一次启动，或需要更新的历史（迟到文件、新规则、新地点） | `dataproc/run_publish.sh <开始> <结束>`，然后按 [Atlas 启动步骤](../live/README.zh.md#从集群快照atlas启动)加载快照 | 先集群，再 PC |
| 停止或重启之后 | `docker compose --env-file .env --env-file compose/atlas.env up -d`，沿用 Redis 状态、Kafka topic 和 checkpoint | PC |
| 增量发布（补齐迟到 GDELT 文件） | `PUBLISH_SINCE=<YYYY-MM-DD> dataproc/run_publish.sh <开始> <结束>` | 集群 |
| 每周：给 dashboard 更新 PortWatch 新数据 | `dataproc/cluster_tasks.py submit portwatch` | 任意电脑，通过任务队列 |
| 不登录集群启动任何集群任务 | `dataproc/cluster_tasks.py submit <类型> [开始 结束]`，然后 `list` / `show <id>` | 任意电脑，通过任务队列 |
| 查看任意时间段 | dashboard 的时间窗口：3 到 120 天、全部历史或任意起止日期 | 浏览器 |

**存储预算**：如果每个 15 分钟点存一个文档，约 220 字节，即每个序列一年 8 MB。按天存储的文档实测约 2.7 KB，即**每个序列一年约 1 MB**，并且仍然每 15 分钟更新。计划范围 4 条序列 × 10 个地点 × 5 年约 200 MB，加上 alert、PortWatch 流量和快照，仍给实时追加留出余量。其他变体留在 HDFS。

**Redis** 与 scorer 放在同一台机器：需要低延迟，丢了可以用快照重建。连接串只放在环境变量或 `.env` 里。

**关键架构取舍说明：**
- **用 JVM Spark Structured Streaming 处理每批约 3,000 行数据**：对单批 40 ms 的计算量而言，Spark 微批调度带来约 2 秒固定开销，从纯单机效率看偏重；但保留它的核心原因是 `stream/scorer.py` 直接调用 `batch/score_spark.py` 的 `prepare_events` 与 `assign_locations`，在 Spark SQL 层保证实时与批处理零口径偏差，同时满足流式计算框架的架构要求。
- **Kafka 多路分发与持久化重放**。`stream/scorer.py` 读取 Kafka 批次，独立运行的 `live/archiver.py` 可以用自己的消费者组把批次写入 canonical Parquet，并在落盘后提交 offset。完整原始数据归档由 Dataproc 每天写入 HDFS。Kafka topic 保留 7 天，scorer 从已有 checkpoint 读取仍在 Kafka 中的批次。
- **三路同步实现的维护权衡**：事件过滤、地理匹配、incident 串联和 30 天 URL 去重分别实现在 Pandas（`slice_red_sea/score.py`）、Spark SQL（`batch/score_spark.py`）和 Python/Redis（`stream/state.py`）中，由 `tests/` 的逐点微分测试锁死一致性。当前阶段将规则结构锁定在 `v2`，调优仅通过配置参数（`locations.yaml`、`alert_min_level`）进行。
- **5 年历史冷启动优化与版本隔离**：`LiveState` 通过 `--history-cache` 将下载过的 `scores_day` 数组缓存在本地磁盘（当 `bootstrap_until` 或 `rules.version` 变化时自动失效），重启只向 Atlas 增量读取缺失天数，而 Dashboard 依然直接查询 Atlas 全量（Redis 离线时自动回退至 MongoDB `latest_point`）。`snapshot_meta` 会记录 `rules_version`，跨版本全量发布需切换 `RISK_MONGO_DB`（如 `gdelt_risk_v3`）或显式传入 `--replace-version`，避免新旧规则数据混写。
- **地点筛选与时间留出隔离说明**：10 个基准地点是结合 2022–2026 年 PortWatch 中断事件类型与安静对照组分布筛选出来的；为避免信息泄漏，所有阈值设定与 gazetteer FeatureID 构建仅限 2025 年前历史，`2025–2026` 年数据严格保留作跨时间盲测。

**协作约定**：

| 事项 | 约定 |
| --- | --- |
| 代码 | GitHub 仓库，每人在自己的分支上开发，合并前运行 `pytest tests/`；在集群上用 `git clone` 和 `git pull` 同步，不再上传 zip |
| HDFS 原始数据 | 只由一个人下载一次，再用 ACL 开放读权限：`hdfs dfs -setfacl -R -m user:<队友>_nyu_edu:r-x <目录>`，上级目录加 `--x` |
| 实验结果 | 每人使用自己的输出目录；改规则就改 `rules.version` |
| 共享服务 | MongoDB 按用途分库（`gdelt_risk_demo` 只由一人写入，个人实验各用一个库）；Redis 和 Kafka 用个人前缀（`--redis-prefix`、`--topic-prefix`） |
| 密钥 | 不提交到 git |
