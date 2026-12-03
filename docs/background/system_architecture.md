# 系统架构设计

## 系统目标与范围

系统持续收集港口及海运咽喉点（maritime chokepoints）周边的新闻，将相关新闻转换为可解释的风险信号，并与该地点自身的历史水平比较。当风险明显升高时，系统生成 alert，并保留驱动报警的事件与新闻证据。

系统同时支持历史回放（backtest），使用 IMF PortWatch 的日级流量数据识别实际 disruption，评估 alert 是否提前出现、是否与实际影响匹配。

## 总体架构（Overall Architecture）

### 三条 Pipeline 的职责

| Pipeline | 核心职责 | 主要触发方式 |
| --- | --- | --- |
| P1：Live Monitoring and Alerts | 处理新增新闻，维护 sliding window，计算风险并报警 | 每 15 分钟 update |
| P2：Historical Data, Baselines, and Indexing | 归档实时与历史数据，计算 baseline，维护搜索索引 | 新批次、夜间任务、历史补数任务 |
| P3：Backtesting and Evaluation | 回放历史新闻，生成历史 alert，与实际 disruption 匹配 | 用户选择地点与时间范围 |

```mermaid
flowchart LR
    gdelt["GDELT<br/>Live / History"]
    kafka["Kafka<br/>Live Batches"]
    live["P1: Live Monitoring<br/>Score / Alert"]
    maintain["P2: Data Maintenance<br/>Archive / Baseline / Index"]
    archive[("HDFS<br/>Historical Data")]
    baseline[("MongoDB<br/>Risk Baselines")]
    search[("Vector Index<br/>Semantic Search")]
    portwatch["IMF PortWatch<br/>Daily Traffic"]
    backtest["P3: Backtest<br/>Replay / Evaluate"]
    serving["Serving Layer<br/>Redis / MongoDB / API"]
    ui["User Interface<br/>Dashboard / Search / Report"]

    gdelt --> kafka
    kafka --> live
    kafka --> maintain
    gdelt -->|History| maintain
    maintain --> archive
    maintain --> baseline
    maintain --> search
    baseline -.->|as-of Baseline| live
    archive --> backtest
    portwatch --> backtest
    live --> serving
    backtest --> serving
    search --> serving
    serving --> ui
```

图中的P3 会复用 P1 的评分与报警模块，以及 P2 的历史 baseline 计算模块

### 组件与存储分工

| 组件 | 职责与数据边界 |
| --- | --- |
| GDELT Adapter / gdeltPyR | 获取指定批次或历史区间的数据 |
| Kafka | 将实时 news 批次分别分发给评分、归档和 embedding consumer |
| Spark Streaming | 按地点维护 24 小时窗口，执行实时风险计算与 alert 判断 |
| HDFS | 保存原始数据、标准化记录和过去各时刻的新闻加权汇总值 `S`；作为长期归档与回测输入 |
| Spark Batch | 从归档新闻计算加权汇总值 `S`，并更新 nightly baseline |
| MongoDB | 保存 baseline、score history、incident、alert、回测任务(和 report 元数据?) |
| Redis | 保存当前 score、排名与 alert 推送状态 |
| Ray | 文本 embeddings |
| Vector Index | 维护 embeddings 的向量索引，支持向量检索 |
| Serving API | 查询当前状态、历史记录、事件证据与搜索结果，提交回测任务并返回 report |

## Pipeline 1：实时监测与报警（Live Monitoring and Alerts）

### 目标、触发与输入输出

每 15 分钟通过 Adapter 获取新增批次，写入 Kafka。P1 消费新增数据，在每个地点的 sliding window 上更新风险。

- **输入**：新增新闻记录、地点、分类与权重规则、当前可用的历史 risk baseline。
- **输出**：最新 risk score、score history、alert 与关联 incident 证据。
- **运行目标**：处理进度持续跟上来源更新周期，并记录实际延迟。

```mermaid
flowchart LR
    batch["15-min Batch<br/>Adapter / Kafka"]
    prepare["Filter and Group<br/>Geo / Category / Incident"]
    window["Sliding Window<br/>24 Hours"]
    baseline[("Risk Baseline<br/>Historical Mean / Std")]
    score["Compute Risk<br/>Weighted Signal / Z-score"]
    decision{"Score >= Threshold?"}
    alert["Create Alert<br/>Contributing Incidents"]
    state[("Persist Results<br/>Redis / MongoDB")]

    batch --> prepare --> window --> score --> decision
    baseline --> score
    decision -->|Yes| alert
    decision -->|No| state
    alert --> state
```

### 分类、聚合与风险计算

**地理关联与分类。** 将事件发生地关联至 50 km 范围内的监测点。保留与中断有关的新闻类别，例如抗议、封锁、袭击、武装冲突、罢工、灾害与海上事故。地理位置不明确、分类不确定或关键字段缺失的记录可以直接丢掉。

**报道数量与事件聚合。** 描述同一实际事件的报道合并为一个 incident，窗口内的全部报道记录均计入报道数，重复报道同样参与累计。报道越多，表示该事件受到的关注越高；通过 `ln(1 + n)` 压缩报道量，使事件贡献随报道数增加而增长，同时保持边际贡献递减。统计仅使用当前时刻已可见且位于窗口内的报道。

计算方式为：

\[
c_i(t) = s_i \times \ln(1 + n_i(t)), \qquad
S_p(t) = \sum_{i \in I_p(t)} c_i(t)
\]

其中，`I_p(t)` 为地点 `p` 在过去 24 小时内的相关 incident，`n_i(t)` 为窗口内该 incident 的报道记录总数（包含重复报道），`s_i` 为严重程度权重，`c_i(t)` 为经过 `ln` 处理后的 incident 贡献值。

\[
z_p(t) = \frac{S_p(t) - \mu_p(t)}{\sigma_p(t)}
\]

`μ` 与 `σ` 根据该地点过去 8 周同一星期几的新闻加权汇总值 `S` 计算。

### Alert 判定与记录

以 `z = 3` 作为示例阈值。每次评分独立判断当前 risk score 是否达到阈值，达到时记录一条 alert。

alert 保存地点、评分时间、risk score、以及对本次 score 有贡献的 incident 列表，即 `c_i(t) > 0` 的 incident。每个 incident 附带其相关新闻、窗口内报道数与贡献值，便于解释本次评分。

## Pipeline 2：历史数据、基线与索引（Historical Data, Baselines, and Indexing）

### 目标、触发与输入输出

P2 为实时评分、回测与搜索准备可复用的数据。它包含持续归档、夜间 baseline 计算，以及异步索引任务。

- **输入**：Kafka 的实时记录、获取的历史记录。
- **触发**：新批次到达、夜间调度、初始化或 backtest 。
- **输出**：可回放的历史数据、按时间生效的 baseline、embeddings 与 vector index。

```mermaid
flowchart LR
    live["Live Batches<br/>Kafka"]
    history["Historical Import<br/>Adapter"]
    archive[("HDFS Archive<br/>Raw / Canonical Data")]
    nightly["Nightly Batch<br/>News Totals / Baselines"]
    baseline[("MongoDB<br/>Versioned Baselines")]
    embedding["Ray Workers<br/>Embeddings"]
    vector[("Vector Index<br/>Semantic Search")]

    live --> archive
    live --> embedding
    history --> archive
    archive --> nightly --> baseline
    archive -.->|History / Rebuild| embedding
    embedding --> vector
```

实时归档与 embedding 使用独立的 Kafka consumer group：归档分支将数据写入 HDFS；embedding 分支直接读取 Kafka 中的新闻，由 Ray 生成 embeddings 并更新 vector index。两条分支独立运行，并复用相同的新闻预处理规则。

nightly job 从 HDFS 读取新闻，复用 P1 的分类、事件聚合与加权计算逻辑，在同一个任务中计算各地点过去各时刻的新闻加权汇总值 `S`，并更新 baseline。导入历史数据或重建向量索引时，从 HDFS 读取新闻，交给同一套 embedding 处理流程。

### Embeddings 与向量索引

搜索采用 vector search（语义检索）：将用户查询与新闻或 incident 转换为 embeddings，通过 vector index 查找语义相关结果，并结合地点、时间与类别等元数据进行过滤。

Ray workers 可以把 embedding 工作分配到 GPU 节点。Faiss 可作为向量相似度检索与聚类的候选库，支持 GPU；是否需要 GPU 索引与具体索引类型取决于数据规模和延迟要求。见 [Faiss 官方文档](https://faiss.ai/)。

## Pipeline 3：回测与评估（Backtesting and Evaluation）

### 目标、触发与输入输出

用户指定地点、时间范围和规则版本后，系统按历史时序重放新闻，得到 alert，再与同一地点的 PortWatch disruption 匹配。

- **输入**：地点列表、报告时间范围、历史新闻、PortWatch 流量与评估配置；事件验证指标还需要相应外部事件目录。
- **输出**：alert、disruption、匹配明细和 report。

```mermaid
flowchart LR
    request["Backtest Request<br/>Locations / Time / Rules"]
    prepare["Prepare Data<br/>Coverage / Warm-up"]
    news[("Archived News<br/>Available-at Order")]
    replay["Replay Shared Logic<br/>P1 Scoring / P2 Baselines"]
    alerts["Simulated Alerts<br/>Scores / Incidents"]
    traffic["PortWatch Data<br/>Traffic Baseline / Drop"]
    disruption["Disruption Labels<br/>Start / Duration"]
    match["Match and Evaluate<br/>Precision / Recall / Lead Time"]
    report["Backtest Report<br/>Timeline / Evidence / Metrics"]

    request --> prepare
    prepare --> news --> replay --> alerts --> match
    prepare --> traffic --> disruption --> match
    match --> report
```

### 数据准备与历史回放

1. 检查请求范围的新闻、PortWatch 与处理产物是否齐全；缺失区间交给 P2 补数。
2. 在报告区间前加载 baseline 历史与窗口预热数据，并扩展评估所需的前后边界。
3. 回放，复用 P1 的过滤、聚合、评分与 alert 规则。
4. 在每个模拟时刻，仅使用当时已可用的新闻、baseline 与 incident 状态；按历史调度时点更新 baseline。
5. 保存模拟 alert 与证据快照，再进行 disruption 匹配和 report 汇总。

### PortWatch disruption 的定义

衡量日级港口流量的正常水平,作为ground truth

初步 disruption 设定为：日流量相对同地点 baseline 下降至少 25%，持续至少 3 天，起始日期记为第一天下降日。流量 baseline 使用过去 8 周相同星期几的数据，并排除 Lunar New Year 等节假日影响。

设 `V_p(d)` 为实际日流量，`B_p(d)` 为该日的历史流量 baseline，则候选下降日满足：

\[
V_p(d) \leq 0.75 \times B_p(d)
\]

只有连续满足至少 3 天时，才形成 disruption

### Alert 匹配与评估指标

以 disruption 起始日 `d` 为参照，匹配窗口为 `d - 14 天` 至 `d + 1 天`。匹配还应要求地点一致，并保存关联 incident；有多个合格 alert 时，用最接近起始日的一条计算lead time。

\[
\text{lead time} = \text{disruption start} - \text{alert time}
\]

lead time 为正表示提前预警，为负表示在下降开始后报警。

| 指标 |
| --- |
| precision |
| Recall |
| lead time |
| ...... |

## 用户触发场景（User Workflows）

### 查看当前风险与 Alert

用户打开 Dashboard，查看各地点的风险排序、当前 score、alert 状态。进入地点详情后，可以查看风险曲线、触发阈值、有贡献的 incident、贡献值和相关新闻。

### 手动运行 Backtest

用户选择地点和时间范围，提交 backtest。系统先显示数据覆盖情况，再按“准备数据 → 回放 → 评估 → 完成”的状态更新进度。

完成后，用户在 report 中对照 alert、新闻 incident 与 PortWatch 流量下降，查看是否匹配、提前多少天、哪些案例没有预警，以及哪些 alert 没有出现后续流量下降。

### 搜索新闻与事件

用户可以在已索引全局数据或某次 backtest 范围内执行 vector search，并按地点、时间、类别过滤。

结果展示 incident 摘要、相关新闻、关联 alert，以及已完成评估中的 disruption 匹配状态。UI 明确区分“已匹配”“未匹配”。

## 实施建议与待决策项（Implementation Considerations and Open Decisions）

### Workflow 编排

可以考虑引入 Temporal 或 Prefect，统一管理以下三类 workflow；TBD：

| Workflow | 触发方式 | 编排内容 |
| --- | --- | --- |
| `live_update` | 每 15 分钟 | 拉取新批次、登记批次、写入 Kafka、记录进度与失败 |
| `nightly_maintenance` | 每晚 | 检查数据完整性、更新 baseline、安排索引补建与快照 |
| `backtest_run` | 用户提交 | 检查覆盖、触发历史补数、运行回放、执行评估、生成 report |

编排器负责任务依赖、重试和运行状态；持续运行的 Kafka consumer 与 Spark 作业负责数据处理。

### 初始化与历史加载策略

两种策略需要比较：

| 策略 | 收益 | 成本与约束 |
| --- | --- | --- |
| 全量预加载 2019 年至今 | 可覆盖更广的历史回测与全局搜索 | 初始下载、存储、处理和索引成本较高；需先验证各来源历史覆盖 |
| 按需加载历史区间 | 初始启动较轻，可逐步扩展 | 首次回测需要等待补数；全局搜索仅覆盖已建立索引的数据 |

无论采用哪种加载策略，都需要在使用 baseline 前检查有效样本数，初始化先准备至少 8 周历史以及窗口额外输入。
