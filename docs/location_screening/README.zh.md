# 用 PortWatch 筛选地点（2022-01-01 至 2026-12-03）

[English](README.md) · 中文

平台应该覆盖哪 10 个地点？一个地点要对评估有用，要么 PortWatch 显示它有**真实、可识别的流量中断**，要么它是流量稳定的**安静对照**。这次筛选只用 PortWatch，不需要 GDELT 数据。

```bash
.venv/bin/python tools/screen_portwatch.py --start 2022-01-01 --end 2026-12-03
```

- **候选**：PortWatch 的全部 28 个咽喉点，加上 11 个港口（有已知事件，或作为繁忙的对照）。
- **输出**：每个地点一行，见 [portwatch_2022-01-01_2026-12-03.csv](portwatch_2022-01-01_2026-12-03.csv)；每次中断一行，见 [episodes_2022-01-01_2026-12-03.csv](episodes_2022-01-01_2026-12-03.csv)。
- **咽喉点的标注规则**与案例研究相同：日过境船次的 3 日均值不超过基线（前 8 周同星期几）的 75%，持续至少 3 天。
- **港口**报告的是每日靠港次数，数值小、波动大，所以改用：7 日均值不超过基线的 60%，持续至少 5 天。

## 发现

1. **数据完整**：每个地点都覆盖 99.7–99.8% 的日期。
2. **流量太小，标签就没有意义。**
   - Magellan（中位数每天 4 艘）被标出 43 次"中断"，Bering（中位数 0）31 次，Balabac、Torres、Ombai 各约 20 次。每天只有几艘船时，正常波动就会越过阈值。
   - Kerch 海峡自 2022 年起长期接近零，38 次中断其实是一种持续状态，不是独立的事件。
   - Tsugaru、Bohai 的下降大多是冬季天气造成的，新闻信号很弱。
3. **港口很少显示中断。** 只有 Baltimore 很明显：2024-03-28 起 7 日均值连续 35 天只有基线的 12%。下面这些都没有越过阈值：
   - 只持续 3 天的美东罢工（New York-New Jersey、Savannah）；
   - 2022 年上海封控，期间靠港次数几乎没有下降；
   - 2024 年的飓风（Houston、Savannah）。

   Odessa 和 Hudaydah 大部分时间接近零。
4. **这种标注方法看不到缓慢的下降。** 2023 年巴拿马干旱让过境量在几个月里逐步减少，8 周基线跟着一起下降，所以没有标出中断。要标注这类情况，需要改用同比基线。
5. **流量大、事件多样的地点**：

| 地点 | 每日过境中位数 | 中断次数 | 主要中断（开始日期、天数、最低比例） |
| --- | --- | --- | --- |
| Strait of Hormuz | 86 | 18 | 2025-11-17（35 天，0.51）；2026 年多次接近零：2026-03-01（35 天，0.00）、2026-07-11（38 天，0.10） |
| Bosporus | 94 | 15 | 2022-03-10（14 天，0.38），乌克兰战争开始时；冬季反复封闭 |
| Luzon Strait | 77 | 18 | 台风季下降，例如 2023-07-24（13 天，0.20）、2024-10-23（26 天，0.23） |
| Taiwan Strait | 239 | 9 | 3–6 天的短暂下降（台风）；2022 年 8 月的军演看不出来 |
| Bab el-Mandeb | 40 | 3 | 2023-12-19（36 天，0.42），即案例研究 |
| Suez Canal | 46 | 2 | 2024-01-11（34 天，0.55），红海袭击的下游影响 |
| Baltimore（港口） | 每天 5 次靠港 | 1 | 2024-03-28（35 天，0.12），大桥倒塌 |
| Malacca、Dover | 221、172 | 0 | 安静、流量大：作为误报的对照组 |

最后一列的原因是根据日期推测的，还需要对照新闻确认，尤其是 2026 年 Hormuz 的几次中断。这本身也是评估工作的一部分。

## 推荐的 10 个地点

| # | 地点 | PortWatch id | 作用 |
| --- | --- | --- | --- |
| 1 | Bab el-Mandeb Strait | chokepoint4 | 冲突（案例研究） |
| 2 | Suez Canal | chokepoint1 | 冲突的下游影响 |
| 3 | Strait of Hormuz | chokepoint6 | 冲突与安全；繁忙咽喉点里中断最多 |
| 4 | Bosporus Strait | chokepoint3 | 战争爆发与天气封闭 |
| 5 | Luzon Strait | chokepoint14 | 台风（用 GDACS 核对） |
| 6 | Taiwan Strait | chokepoint11 | 台风与地缘紧张；候选中最繁忙 |
| 7 | Baltimore | port103 | 突发事故：新闻信号本不应能预测，用来检验系统不会"假装能预测" |
| 8 | Panama Canal | chokepoint2 | 缓慢发生（干旱），用来展示这种标注的局限；可选 |
| 9 | Malacca Strait | chokepoint5 | 安静对照 |
| 10 | Dover Strait | chokepoint9 | 安静对照 |

合计约 65 次带标签的中断，分为四类（冲突、天气、事故、缓慢发生），另有两个干净的对照组。这足够按事件类型计算精确率、召回率和提前量，也能留出 2025–2026 年做验证。

**排除的地点**：
- Kerch：长期战争状态，不是独立的事件。
- 低流量海峡：都是噪声。
- 其他港口：检测不到中断，或者根本没有流量。
- Cape of Good Hope：红海危机期间流量反而*上升*，而这种标注只能识别下降。

**需要团队决定**
- 保留 Panama，并为缓慢下降增加同比标注？还是换成 Korea Strait（台风）？
- 全量历史进入 HDFS 之后，还要用 GDELT 数据为每个地点建立 gazetteer（FeatureID）。

## 决定（2026-12-04）

团队采用推荐的 10 个地点，定义在 [common/locations.yaml](../../common/locations.yaml)。Bab el-Mandeb 和 Suez 沿用案例研究的设置，不做改动。其余 8 个的坐标、半径和区域框是暂定的，FeatureID 列表为空，等用全量历史建立 gazetteer 后再补。Baltimore 使用港口的标注设置（7 日均值、不超过基线 60%、至少 5 天）。

**评估口径说明（地点筛选与时间留出隔离）：** 由于地点筛选阶段检查了 2022–2026 年的 PortWatch 中断分布以覆盖冲突、天气、事故、缓发旱情和安静对照组，2022–2024 年区间主要衡量基准集内的表现，而非对全局地理的无先验抽样。因此，所有规则阈值调优与 gazetteer FeatureID 扩充均严格限定在 2025 年之前的历史数据上进行，2025–2026 年完全留出作为跨时间（out-of-time）盲测验证集。

## Gazetteer 审核（2026-12-04）

在全量 canonical 层上运行了 `tools/find_feature_ids.py`，输出保存在 [feature_ids_2022-01-01_2026-12-03.txt](feature_ids_2022-01-01_2026-12-03.txt)。据此对 `common/locations.yaml` 做了以下修改：

| 地点 | 修改 | 原因 |
| --- | --- | --- |
| Hormuz | 加入阿曼湾（伊朗、阿曼两个编码）、Sirik、Jask、Fujairah | 油轮遭扣押或袭击的海域，都在 70 km 圆圈之外。迪拜（42,612 条）不加 |
| Bosporus | 圆圈移到"Bosphorus"编码上，半径 2 km；并加入该编码 | 25 km 的圆圈包进了伊斯坦布尔市区编码：31,992 条城市新闻，海峡本身只有 471 条 |
| Luzon | 加入巴士海峡（两个编码）、Batanes 省、Balintang 海峡 | Batanes 是省级编码，圆圈匹配不到 |
| Taiwan Strait | 半径 120 → 80 km；加入"Taiwan Strait (general)"、金门 | 原来的圆圈包进了台湾西部的内陆城市；金门（海警事件）在圈外 |
| Baltimore | 中心移到港区，半径 25 → 10 km；加入 Patapsco 河 | 保留大多数港口新闻所在的市区编码，排除县、大学和郊区 |
| Panama | 圆圈移到"Panama Canal"编码上，半径 10 km；加入 Miraflores 船闸 | 巴拿马城（3,159 条全国性新闻）比运河本身（1,463 条）还多 |
| Malacca | 半径 60 → 50 km | 排除吉隆坡郊区 Puchong |
| Dover | 不变 | 安静的对照组；多佛和福克斯通本身就是港口城镇 |

这些计数印证了案例研究的发现 1：信号往往落在海域的命名编码上（"Taiwan Strait (general)" 5,954 条、"Gulf of Oman" 6,827 条）。

**还要完成的（按评估约定）**
- **用 2025 年以前的数据重跑。** 这次审核统计的是 2022–2026 年的地名编码。虽然没有用到任何中断或 alert 信息，只看了各地名出现的频率，但上面的约定把 2025–2026 年留作检验。用 `--end 2024-12-31` 重跑，确认选中的 FeatureID 排名不变。
- **搜索海峡本身的名称。** 结果里没有出现名为"Strait of Hormuz"、"English Channel"或"Strait of Malacca"的编码，可能被城市新闻挤出了前列。用 `--pattern` 可以在全球范围内列出这类名称。

```bash
SPARK_EXECUTORS=8 SPARK_EXECUTOR_CORES=4 dataproc/submit.sh tools/find_feature_ids.py --config live/config_live.yaml \
  --events hdfs:///user/$USER/gdelt-risk/canonical/gdelt_events --start 2022-01-01 --end 2024-12-31 \
  --pattern "hormuz|persian gulf|arabian gulf|gulf of oman|bosphorus|bosporus|marmara|bashi|luzon strait|taiwan strait|kinmen|patapsco|key bridge|chesapeake|panama canal|gatun|miraflores|malacca|english channel|strait of dover" \
  2>/dev/null > ~/feature_ids_pre2025.txt
```
