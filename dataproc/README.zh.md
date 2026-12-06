# 在 NYU Dataproc 上运行

[English](README.md) · 中文（组内沟通用；正式文档以英文版为准）

运行系统请按主 README 的「运行系统」一节（[README.zh.md](../README.zh.md)）操作；本文件保留集群的细节和实测结果。

依据 NYU 文档：[登录](https://services.rt.nyu.edu/docs/cloud/dataproc/intro/)、[数据上传](https://services.rt.nyu.edu/docs/cloud/dataproc/data_management/)、[Spark/YARN](https://services.rt.nyu.edu/docs/cloud/dataproc/computation/)。

## 集群情况（2026-12-03 环境检查）

| 项目 | 情况 | 对本项目的影响 |
| --- | --- | --- |
| 登录 | 用 NYU Google 账号打开 https://dataproc.hpc.nyu.edu/ssh，得到主节点 `nyu-dataproc-m` 上的终端；用户名为 `<NetID>_nyu_edu` | 所有命令在这个终端里运行 |
| 软件 | Spark 3.5.3、Python 3.11；driver 和 executor 均有 pandas 2.1.4、pyarrow 16.1.0、yaml、requests；所有节点都是 UTC | 不需要另外打包 Python 环境 |
| 网络 | 登录节点和 executor 都能访问 GDELT 和 GitHub | 用 `git clone` 拿代码；集群直接下载数据 |
| HDFS 配额 | 空间 500 GB，**文件数 30 万个** | 输出改为每个分区一个文件 |
| 节点 | 4 到 43 个（自动伸缩），每个 56 GB 内存、16 vCore | 空闲后第一个任务会等 3 到 5 分钟扩容，期间出现 `Initial job has not accepted any resources` 属于正常 |
| Spark 默认值 | cluster 模式，每个任务 2 × 1 核 × 2 GB | 必须通过 `submit.sh` 提交：client 模式，默认 4 × 2 核 × 4 GB，可以用 `SPARK_EXECUTORS`、`SPARK_EXECUTOR_CORES`、`SPARK_EXECUTOR_MEMORY`、`SPARK_SHUFFLE_PARTITIONS` 覆盖 |

## 第 0 步：拿到代码

```bash
git clone https://github.com/yuxiinz/gdelt-risk.git ~/gdelt-risk && cd ~/gdelt-risk
```

以后用 `git pull` 更新。如果是私有仓库，需要用 GitHub token 或 SSH key。路径中不要有空格。

备用方式：在本机运行 `dataproc/package_code.sh`，生成 `dist/gdelt-risk-code.zip`，在网页终端里用 "Upload File" 上传后执行 `unzip -o`。

## 第 1 步：环境检查

```bash
dataproc/check_env.sh            # → dataproc/env_report.txt
```

如果 executor 缺少依赖，运行 `dataproc/build_env.sh`（venv 加 venv-pack，之后 `submit.sh` 会自动分发）。如果 executor 不能访问外网，在命令前加 `SPARK_MASTER='local[*]'`，改在登录节点上下载。

## 第 2 步：最小端到端（约 10 分钟，不需要上传数据）

```bash
dataproc/run_smoke.sh            # → dataproc/smoke_report.txt
```

1. 集群下载 2023-12-14 至 15 两天的 GDELT 到 HDFS；
2. 在 YARN 上评分；
3. 在登录节点上用 `local[2]` 再评一次；
4. 两者逐点比较。

**2026-12-03 结果：通过。**

| 步骤 | 结果 | 耗时 |
| --- | --- | --- |
| 下载 | 768 个文件，45.7 万事件、124.8 万报道，0 缺失，HDFS 上 64 MB | 231 秒 |
| YARN 评分 | 1,720 条地点关联、4,608 个分数点 | 237 秒 |
| 登录节点 local[2] 评分 | 同上 | 200 秒 |
| 比较 | 全部一致 | — |

数据这么小时，时间主要花在固定开销上，所以单机更快。这可以作为基准测试的第一个数据点。

## 第 3 步：一段有意义的区间

```bash
SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_month.sh 2023-11-01 2023-12-31   # → dataproc/month_report.txt
```

下载两个月数据（约 2 GB）写入 canonical 层，评分结果写到 `features_<START>_<END>`。如果 `dataproc/expected/<START>_<END>/` 存在，会自动与它逐点比较。仓库里带了 2023-11-01 至 12-31 的预期结果，由本机用 pandas 参考实现、对该时段重新下载的数据算出：136 条 alert、140,544 个分数点。

下载主要是在等网络，所以临时多要一些 executor 会更快。重跑同一区间只覆盖对应日期的分区。加 `SKIP_INGEST=1` 可以跳过下载，直接对 HDFS 里已有的数据重新评分。

**2026-12-03 结果：通过。** 用 8 × 4 核下载：每张表 11,712 个文件，事件 1,189 万行、报道 3,217 万行，上游缺 9 批，0 失败，用时 607 秒；HDFS 中事件 0.67 GB、报道 1.2 GB。评分与 pandas 参考结果逐点一致：36,391 条地点关联、140,544 个分数点、136 条 alert。（第一次比较发现的是*参考结果*少了 90 条 Suez 事件：案例研究的下载框止于东经 32°。下载框已放宽、预期结果已重建，见 [findings](../docs/findings_red_sea.zh.md)。）

## 全量历史（只需一次）

canonical 层与地点、规则都无关，所以全量只下载一次，在后台按月分段进行。脚本逐日检查 HDFS（事件和报道、两条流），只下载缺失的日期，所以中断后用同一条命令重跑，就会正好补上缺口：

```bash
nohup env SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_ingest.sh 2022-01-01 2026-12-03 > ~/ingest.log 2>&1 &
tail -f ~/ingest.log
```

2022 年实测（8 × 4 核）：每月约 400 秒（0 失败，上游偶尔缺几个批次）。5 年约 6.5 小时、55 GB、1.5 万个文件。结束日期用昨天：当天的 GDELT 还不完整。全量的评分和发布要等地点和规则定下来再做，因为二者都会改变分数。

**2026-12-04 结果：完成。** 2022-01-01 至 2026-12-03 已全部进入 HDFS：事件 17.2 GB，报道 28.7 GB，共 1.57 万个文件。1,798 天中有 1,781 天有数据。**GDELT 自己在约 2025-06-14 17:00 到 2025-07-02 02:30 UTC 之间没有任何文件**（上游每个 15 分钟文件都返回 404）。这些日期记为缺失、不再重试；评估时排除这段中断以及之后 28 天的基线恢复期（`common/rules.yaml` 中的 `exclude_periods`）。

## 回测（全量历史和 gazetteer 完成之后）

```bash
nohup env SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/run_backtest.sh 2022-01-01 2026-12-02 > ~/backtest.log 2>&1 &
```

对平台的全部地点，这个脚本会：
1. 拉取 PortWatch 标签和 GDACS 灾害；
2. 对 canonical 层评分两次，分别用两条 GDELT 流和只用英文；
3. 分别运行 `batch/evaluate_spark.py`。

结果写到 `dataproc/backtest/<流设置>/`（`metrics.csv`、`alerts.csv`、`disruptions.csv`），文件很小，可以提交到仓库供报告使用。

## 第 4 步：发布到 MongoDB Atlas，供实时层使用

实时层在 PC 上，集群连不到它；两边通过 MongoDB Atlas 交接（见 [docs/design.md](../docs/design.zh.md) 第 6 节）。

```bash
python3 -m pip install --user pymongo dnspython          # 只需一次
export RISK_MONGO='mongodb+srv://USER:PASSWORD@cluster0.n27g0fr.mongodb.net/'
dataproc/run_publish.sh 2026-10-01 2026-12-02             # → dataproc/publish_report.txt
```

0. 拉取从开始日前 10 周到今天的 PortWatch 日度流量并标注中断（标签用于评估，流量给 dashboard）；
1. 把这段时间下载进 canonical 层（`SKIP_INGEST=1` 则复用已有数据）；
2. 用 `live/config_live.yaml` 评分（只用英文流，存 4 条序列）；
3. `bootstrap_live.py --target snapshot` 把截至结束日的实时状态、分数历史、alert 和 PortWatch 流量写进 Atlas。

所有写入都在 driver（即 master 节点）上进行，Atlas 的 Network Access 只需加入 master 的地址，报告里会打印出来。然后在 PC 上运行 `./live/run_live.sh atlas`（见 [live/README.md](../live/README.zh.md)）。

结束日期尽量接近今天：PC 会从那里开始用 GDELT 存档补跑到当前。

**2026-12-04 结果：通过。** `run_publish.sh 2026-10-01 2026-12-02` 约 16 分钟：下载 524 秒（12,096 个文件，无缺失），评分 231 秒，发布 193 秒。共发布 504 个按天存储的分数文档、25 条 alert，以及 7,448 条操作的快照（0.2 MB）。PC 加载快照、补跑后落后 GDELT 1 分钟。

## 容量

每天约 30 MB（events 14 MB + mentions 16 MB），每年约 11 GB。2019 年至今约 87 GB，按 3 副本约 260 GB，在 500 GB 空间配额内；每个"流 × 日期"一个文件，8 年约 2.3 万个文件，在 30 万个的上限内。

## 文件

| 文件 | 作用 |
| --- | --- |
| `submit.sh` | spark-submit 封装：YARN client 模式、UTC、资源参数；如果存在 `env.tar.gz` 就一并分发 |
| `check_env.sh`、`env_probe.py` | 第 1 步 |
| `run_smoke.sh`、`compare_outputs.py` | 第 2 步；`compare_outputs.py` 可以与 pandas 参考结果（`--pandas-out`）或另一份 Spark 输出（`--spark-ref`）比较 |
| `run_month.sh`、`expected/` | 第 3 步 |
| `run_ingest.sh` | 全量历史，按月分段 |
| `run_benchmark.sh` | Benchmark：扩展性与引擎对比（见 [benchmark/README.md](../benchmark/README.zh.md)） |
| `run_backtest.sh` | 全部地点的回测，两种流设置 |
| `run_publish.sh` | 第 4 步 |
| `diagnose_diff.py` | 比较失败时用：按地点、变体、日期列出哪些事件和分数点不一致 |
| `run_slice.sh` | 可选：把本机的切片数据传上去，与 pandas 参考实现比较 |
| `build_env.sh`、`requirements-cluster.txt`、`package_code.sh` | 备用：打包 Python 环境、打包代码 |

实时层（Kafka、Redis、MongoDB、scorer、dashboard）不在集群上运行，原因见 [docs/design.md](../docs/design.zh.md) 第 6 节。
