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
| 从终端登录（2026-12-07 实测） | 在电脑上用 NYU 账号登录 gcloud 后，`gcloud compute ssh nyu-dataproc-m --project=hpc-dataproc-19b8 --zone=us-central1-f` 可以直接登录；主节点没有公网地址，gcloud 自动走 Google 的 IAP 隧道 | 不是只能用浏览器终端 |
| 后台任务（2026-12-07 实测） | 允许使用 `crontab`；用 `nohup` 启动的进程在 SSH 断开后继续运行（`KillUserProcesses` 未开启）；学生账号不能用 Dataproc 任务接口（`gcloud dataproc jobs ...`） | 长任务用 `nohup`；可以通过[任务队列](#第-5-步任务队列不登录集群也能启动任务)不登录就启动任务 |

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

## 第 5 步：任务队列（不登录集群也能启动任务）

主节点没有公网地址，外面连不进来启动任务。所以改为在主节点上用 cron 每 5 分钟主动连一次 Atlas，取出最早排队的任务，运行对应的脚本。任何有 Atlas 连接字符串的人都能在自己电脑上排队任务（`common/tasks.py`）。

由用来运行任务的那个集群账号，在主节点上设置一次：

```bash
python3 -m pip install --user pymongo dnspython     # 只需一次；第 4 步装过就不用
install -m 600 /dev/null ~/.gdelt-risk.env
nano ~/.gdelt-risk.env            # 只写一行：RISK_MONGO='mongodb+srv://USER:PASSWORD@cluster0.n27g0fr.mongodb.net/'
dataproc/install_task_runner.sh   # 添加 cron 设置（每 5 分钟一次）；加 --remove 则删除
systemctl is-active cron          # 应输出 active
```

这是集群上唯一保存连接字符串的地方。文件只有你自己能读；最好给 runner 单独建一个 Atlas 数据库用户，需要时可以单独撤销。runner 运行的是主节点上当前检出的代码，要更新就在主节点上 `git pull`。

之后在任何一台电脑上（先 `source .env`）：

```bash
.venv/bin/python dataproc/cluster_tasks.py submit check          # 无害的第一次测试
.venv/bin/python dataproc/cluster_tasks.py submit portwatch      # 给 dashboard 更新 PortWatch 新数据
.venv/bin/python dataproc/cluster_tasks.py submit publish 2022-01-01 2026-12-06 --set SKIP_INGEST=1
.venv/bin/python dataproc/cluster_tasks.py list                  # 最近的任务，以及 runner 上次轮询的时间
.venv/bin/python dataproc/cluster_tasks.py show <id>             # 状态和日志末尾
.venv/bin/python dataproc/cluster_tasks.py cancel <id>           # 取消排队中的任务，或停止正在运行的任务
```

| 类型 | 日期 | 可设置（`--set`） | 运行 |
| --- | --- | --- | --- |
| `check` | — | — | `check_env.sh` |
| `portwatch` | — | — | `refresh_portwatch.py`：按已发布的配置，把 PortWatch 流量更新到今天；不动分数和快照 |
| `ingest` | START END | `SPARK_EXECUTORS`（1–16）、`SPARK_EXECUTOR_CORES`（1–8） | `run_ingest.sh` |
| `publish` | START END | 以上两项、`SKIP_INGEST=1`、`PUBLISH_SINCE=YYYY-MM-DD` | `run_publish.sh` |
| `backtest` | START END | `SPARK_EXECUTORS`、`SPARK_EXECUTOR_CORES` | `run_backtest.sh` |
| `benchmark` | — | `SIZES`（`1`、`10`、`100`）、`PHASES`（`subtask`、`scoring`） | `run_benchmark.sh` |

- 只有这几种任务。日期和设置必须符合固定格式，排队时检查一次，在集群上运行前再检查一次，而且不经过 shell 启动脚本。Atlas 里的任务文档如果被改成别的内容，只会被标记为失败（"rejected"），不会运行。
- **每天自动 ingest**：每天 UTC 01:00 之后，runner 自己排一个最近 7 天的 `ingest`（在 `list` 里显示为 `daily-ingest-<日期>`）。只下载 HDFS 里还没有的日期，通常几分钟就完成，也会补上 runner 停机期间漏掉的日期。电脑上不存原始数据，这里就是归档。`task_runner.py --no-schedule` 可以关掉。
- 同一时间只运行一个任务（`flock`）。运行中每分钟发一次心跳；超过 15 分钟没有心跳的任务（比如主节点重启了）会在下次轮询时标记为失败。任务运行超过 12 小时会被停止。
- 日志：`~/gdelt-risk-tasks/runner.log`，旁边每个任务各一个日志文件；日志最后 60 行也会存进任务记录（用 `show` 查看）。
- 如果 `list` 显示 runner 超过 15 分钟没有轮询，要么 cron 停了，要么主节点的出口地址变了、被 Atlas 拒绝。看 `runner.log` 就知道是哪种；地址变了就把新地址（`curl -s https://api.ipify.org`）加进 Atlas 的 Network Access。
- dashboard 的接口 `/api/tasks` 可以只读查看队列。排队任务只能用 `cluster_tasks.py`，因为 dashboard 没有登录验证。

**2026-12-08 结果：通过。** 在笔记本上排队、在 master 上运行：先手动运行 runner 跑完 `check`（3 分钟）和 `portwatch`（1 分钟）；装好 cron 后，runner 自己排并跑完了 `daily-ingest-2026-12-07`（3 分钟），把截至 2026-12-07 缺的日期存进了 HDFS。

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
| `install_task_runner.sh`、`task_runner.py`、`cluster_tasks.py`、`refresh_portwatch.py` | 第 5 步：cron 设置、主节点上的 runner、排队任务的命令行、只更新 PortWatch 的脚本 |
| `diagnose_diff.py` | 比较失败时用：按地点、变体、日期列出哪些事件和分数点不一致 |
| `run_slice.sh` | 可选：把本机的切片数据传上去，与 pandas 参考实现比较 |
| `build_env.sh`、`requirements-cluster.txt`、`package_code.sh` | 备用：打包 Python 环境、打包代码 |

实时层（Kafka、Redis、MongoDB、scorer、dashboard）不在集群上运行，原因见 [docs/design.md](../docs/design.zh.md) 第 6 节。
