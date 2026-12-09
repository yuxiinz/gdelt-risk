# Supply Chain Risk Monitor

Every 15 minutes, the monitor ranks nine maritime chokepoints and the Port of Baltimore by how unusual local coverage of threats, strikes and violence has become. A logistics analyst can investigate a warning, read the articles behind it and check whether vessel traffic fell. The project selected ten sites from 39 candidates, including busy routes with steady traffic for comparison. [GDELT event data](https://gdeltproject.org/data.html) · [IMF PortWatch methodology](https://portwatch.imf.org/pages/data-and-methodology)

## System architecture

The platform’s **distributed microservice architecture** spans NYU’s Dataproc cluster, MongoDB Atlas and a monitoring host. A **Lambda architecture** connects two scoring paths to one dashboard. The cluster reconstructs historical scores using information available at the time, and the live services apply the same rules as news arrives.

![GDELT feeds both the Dataproc cluster and the live producer. A Docker Compose host runs live scoring, Redis and the dashboard. MongoDB Atlas connects historical scores and PortWatch traffic to live results.](figures/architecture.svg)

**The cluster** archives raw news and can rebuild scores when reports arrive late or a rule changes. Spark groups related events into incidents and adjusts for changes in worldwide news volume. The cluster publishes scores, alert evidence, vessel traffic and a snapshot of the scoring state to Atlas. In about ten minutes it ingested the November–December 2023 archive of 11.89 million events and 32.17 million mentions.

**Docker Compose** runs the producer, streaming scorer and web service in separate containers on one PC or VM. The producer queues batches in Kafka so collection can continue while the scorer catches up. Persistent volumes retain the queue, scoring state and checkpoints across restarts. The default live feed uses English-language news because translated batches can arrive over an hour later.

Three run modes use these services. **Local live** builds its own history and follows the feed. **Red Sea replay** runs archived batches through the same scorer. Both use local MongoDB. **Atlas live**, shown above, restores the cluster snapshot into Redis and adds new scores to the shared history. A 36-day replay matched historical scoring at all 3,456 quarter-hour intervals.

### Technology stack

| Responsibility | Technologies and their roles |
| --- | --- |
| Data sources | GDELT 2.0 Events and Mentions supply news records and article links. IMF PortWatch supplies vessel counts through ArcGIS. GDACS records identify natural hazards during historical evaluations. |
| Historical processing | Hadoop YARN allocates Google Cloud Dataproc resources to Apache Spark. PySpark and Spark SQL process date-partitioned Parquet in HDFS. PyArrow, pandas and NumPy support data exchange and reference calculations. Bash and cron automate cluster jobs. |
| Live processing and storage | Apache Kafka buffers news for Spark Structured Streaming. Redis holds recent activity and rankings, and Redis Pub/Sub broadcasts alerts. MongoDB stores historical scores, evidence and traffic, locally or in Atlas. |
| API and dashboard | FastAPI and Uvicorn serve a JSON REST API and push alerts via Server-Sent Events. React, TypeScript and CSS power the interface, SWR refreshes data, and amCharts 5 draws maps and timelines. |
| Build | Docker packages the services, including Java 17 for the Spark scorer. uv locks Python 3.11 dependencies. Node.js, npm and Vite build the dashboard. Shared scoring rules are written in YAML. |
| Validation and reporting | pytest checks scoring consistency. Benchmarks compare Spark, Dask and Hadoop Streaming MapReduce on the same task. Matplotlib produces case-study charts and PlantUML generates the architecture diagram. |

<details>
<summary>Supporting libraries and tools</summary>

The Python services fetch feeds with Requests, read rules with PyYAML and connect to Kafka, Redis and MongoDB through kafka-python, redis-py and PyMongo. Oxlint checks the TypeScript dashboard.

</details>

## Reading the dashboard

The global map and ranking show the latest incident-weighted scores using the default geographic match. Warmer, larger markers mean a higher **Risk z** or **Long-run %**, depending on the map toggle. Select a site to open its history.

![Global map with Baltimore ranked first. Its current z is 1.7, its long-run level is 80%, and two alerts fall in the selected 30 days.](web1.png)

| Dashboard field | How to interpret it |
| --- | --- |
| **Current z / z at end of window** | Compares 24 hours of adjusted coverage with the site’s 28-day baseline, which excludes the latest 24 hours. Zero is the recent median. Higher positive values mean larger spikes relative to usual variation. In a historical view the tile follows the end of the selected window. |
| **Long-run level** | Ranks coverage against all earlier readings for the same site and settings. Baltimore’s **80%** means coverage exceeded roughly four in five past readings. The percentile can stay high as the recent baseline adjusts to a prolonged crisis. |
| **Relevant events** | Counts distinct qualifying events mentioned in the trailing 24 hours. Several articles can describe one event. Baltimore has **21**. |
| **Status / Alerts in view** | **Alert** flags a warning in the past 24 hours. **Alerts in view** counts warnings in the selected series and period. A warning requires **z ≥ 3** and at least **two** relevant events. The rule can trigger again after z falls below **2**. |

The header distinguishes feed freshness from processing speed. **Latest batch** gives the GDELT timestamp in UTC. **Updated** is time since scoring finished. **Batch lag** measures the delay from the batch timestamp to scoring. **Scoring** shows a median of **830 ms** per batch over up to 96 recent batches. The last two labels show that the live service added **592 batches** to history prepared through **3 December 2026**.

### Investigating a warning

**Location match** defines which reports count as local. *Radius only* accepts nearby events. The default *Gazetteer* adds named waterways associated with the site. Where available, *Region box* covers a wider area and *Region box + country* includes country-level reports. **Signal** determines how articles count. *Incident-weighted* groups related events and weights coverage by severity. *Event-weighted* scores each event separately. *Article count* counts distinct new links.

**From / To** sets custom dates. The presets show 3, 14, 30 or 120 days, and **All** opens the full history. Red ticks on the timeline mark alerts. **Latest** returns to the newest data. Short windows show 15-minute scores. Wider views show hourly, six-hourly or daily peaks.

![Baltimore’s 80-day view shows five alert markers, its historical percentile, daily port calls and the evidence list for November alerts.](web2.png)

Baltimore ranks first at **z = 1.7**, below the alert threshold, with **Normal** status. Widening the window from **30 to 80 days** brings **five** alerts into view, up from **two**. The **25 November 2026, 04:45 UTC** alert reached **z = 3.5** and the **90th percentile**, with **25 relevant events**. “From batch history” identifies an alert computed from archived news. Selecting its red triangle or row opens the contributing incidents and article links.

**PortWatch** counts port calls at Baltimore and transits at chokepoints. The solid line smooths daily traffic, the dashed line shows expected traffic and shading marks a sustained drop. Baltimore compares each weekday with the previous eight weeks. Its seven-day mean must stay at or below 60% of that baseline for at least five days. PortWatch publishes weekly, so this chart can lag the news.

## What the Red Sea case showed

The August 2023–March 2024 backtest used English and translated news. Applying the traffic rule to PortWatch counts placed the start of the Bab el-Mandeb disruption on **19 December 2023**. The three-day mean of ship transits fell as low as **42% of the usual weekday level**. The location match changed how much warning the analyst received.

| News counted for Bab el-Mandeb | Earliest warning in the 30 days before onset | False alarms in the quiet period before 7 October |
| --- | ---: | ---: |
| Events within 50 km of the strait | 21.6 days | 0 |
| Same radius plus reports tagged to the Red Sea or Gulf of Aden | 28.8 days | 4 |

Including named waters bought about a week of warning. All four quiet-period false alarms came from reports tagged to the wider Red Sea. At Suez, **27%** of alerts under the default rule preceded a disruption, compared with **28%** for randomly timed alerts. With three disruptions across two sites, these lead times describe this crisis.

<details>
<summary>View the Bab el-Mandeb traffic and warning chart</summary>

![Bab el-Mandeb daily ship transits and news scores from August 2023 to March 2024. Blue ticks mark alerts and orange shading marks the traffic disruption.](figures/bab_el_mandeb.png)

</details>
