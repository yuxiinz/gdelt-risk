# benchmark：扩展性与引擎对比

[English](README.md) · 中文

两个问题，由 [dataproc/run_benchmark.sh](../dataproc/run_benchmark.sh) 在 NYU Dataproc 上运行，所有耗时都追加写入 `dataproc/benchmark/results.csv`。

**1. 完整评分任务的扩展性如何？** `batch/score_spark.py` 对平台的 10 个地点分别在以下环境运行：
- 单机：master 节点上的 `local[16]`（和其他节点一样是 16 vCore、56 GB）；
- 集群：YARN，8 个 executor × 4 核；
- 在 10% 数据量上，再用 2、4、8、16 个 executor（强扩展性）。

**2. 对扫描为主的步骤，引擎有没有影响？** 只用一个子任务，在 [subtask.py](subtask.py) 里统一定义，保证每个引擎算的是同一件事：
- 按 CAMEO 类别和事件时效筛选事件；
- 匹配到 10 个地点（半径或 FeatureID）；
- 按地点和日期统计事件数与权重和。

它在四种引擎上运行，由 [compare_subtask.py](compare_subtask.py) 逐行检查输出是否一致：

| 引擎 | 在哪里跑 | 输入 |
| --- | --- | --- |
| Spark 单机 | master 上的 `local[16]` | HDFS 中的 canonical Parquet |
| Spark 集群 | YARN，8 × 4 核 | HDFS 中的 canonical Parquet |
| Dask | master 上的 16 个进程 | 同一份 Parquet 的本地副本（拷贝时间单独计） |
| Hadoop Streaming MapReduce | YARN | Spark 导出的 tab 分隔文本（导出时间单独计）；Python 写的 mapper 和 reducer |

完整的评分逻辑（incident 串联、30 天 URL 去重、因果基线）没有用 Dask 或 MapReduce 重写。那样只会复制最容易出错的代码，却看不出多少东西，所以引擎对比只限于这个子任务。

**数据量**按 canonical 层的时间跨度划分：

| 数据量 | 时间跨度 | 事件数（约） |
| --- | --- | --- |
| 1% | 18 天（2024-06-01 至 06-18） | 约 300 万 |
| 10% | 6 个月（2024-01 至 06） | 约 3,300 万 |
| 100% | 2022-01 至 2026-11 | 约 3.3 亿 |

单机只跑到 10%，因为单个节点到这里已经很慢。

```bash
python3 -m pip install --user "dask[dataframe]==2024.8.0"            # 只需一次，Dask 引擎用
nohup env SIZES="1 10" dataproc/run_benchmark.sh > ~/benchmark.log 2>&1 &
nohup env SIZES="100" dataproc/run_benchmark.sh > ~/benchmark100.log 2>&1 &
```

**本机已验证**（案例研究数据，2023-12-01 至 12-18）：Spark、Dask 和 MapReduce（mapper | sort | reducer）得到相同的 35 行。

**报告中要说明的地方**
- master 节点和集群都和其他同学共用，耗时有波动。尽量在集群空闲时运行，10% 的实验最好重复几次。
- 空闲一段时间后的第一个 YARN 任务要等几分钟才能扩容出节点。`wall_seconds` 包括这段等待（以及 Spark 启动时间）；`job_seconds` 只算子任务本身。
- Dask 只在单节点上运行：课程集群没有 YARN 上的 Dask 调度器；它读本地副本，因为这里没有 HDFS 客户端。
