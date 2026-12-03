# Global Supply Chain Risk Early-Warning Platform

Big Data Final Project Proposal

## Problem Statement

Supply chain teams learn about port and shipping disruptions late. Strikes, unrest, attacks on ships and natural hazards show up first in global news, in many languages, often days before they reduce traffic at a port. GDELT already structures world news from more than 100 languages every 15 minutes ([source](https://datahub.aalto.fi/en/data-sources/the-gdelt-database)) and is free for any use, but nobody turns it into a risk signal for a specific port or strait. Ingesting every batch, keeping years of history, geo-joining hundreds of millions of events and embedding millions of headlines cannot be done on one machine in production.

## Project Objective

Build a pipeline that turns the live GDELT stream into an **early-warning risk score** for the 50 busiest container ports and six maritime chokepoints. The score is anomaly detection, not a forecast: it measures how unusual local news is compared with each location's own history. We then test on 2019-to-present data whether the score rises before port and chokepoint traffic actually falls, using daily traffic from [IMF PortWatch](https://worldbank.github.io/alternative-data-for-crisis/notebooks/disruptions-business-trade/maritime-port-activity.html).

- Process each 15-minute GDELT update within one cycle.
- Report lead time, event precision, impact precision and recall (defined under Implementation Scope).
- Benchmark 1%, 10% and 100% of the data on one machine versus the NYU Dataproc cluster, comparing MapReduce, Spark and Dask.
- Optional: a model that predicts traffic drops in the next N days, compared against the score.

## Tech Stack

The open-source base is [gdeltPyR](https://pypi.org/project/gdelt/), a single-machine GDELT downloader that we scale out into distributed producers.

&#91;embedded content: system architecture · sources to serving\]

- **Kafka** fans each live batch out to three consumers (scoring, the HDFS archive, embeddings), keeps data if a consumer fails, and replays history for live demos.
- **Spark Streaming** keeps 24-hour rolling windows per port and scores them against baselines that **Spark batch** computes nightly from HDFS.
- **Redis** holds only current state (latest scores, risk ranking, alert cooldowns, alert push); **MongoDB** keeps baselines, full score history and alerts.
- **Ray** embeds headlines in parallel; the **vector database** groups articles about the same incident, so each alert links to one incident and analysts can search by meaning.

## Business Value

Supply chain, logistics and insurance teams gain days to reroute shipments, pull forward orders or reprice cover before traffic at a port actually falls. Vendors such as Everstream Analytics and Resilinc sell this as a service; we show the core capability can be built on open data. The report will measure lead time on cases such as the 2021 Suez Canal blockage and the 2023–2024 Red Sea shipping attacks, and state plainly where sudden events leave no head start.

## Implementation Scope

**Data:** GDELT 2.0 (live stream and history from 2019), IMF PortWatch (daily port and chokepoint traffic, the outcome we validate against), GDACS and NOAA (hazards, weather), ACLED, UCDP and EM-DAT (recorded events), Wikidata (place names).

**Evaluation:**

1. **Disruption:** daily traffic at least 25% below the port's baseline for 3 or more days; the start is the first day of the decline. The baseline uses the same weekday over the previous 8 weeks, with holidays such as Lunar New Year excluded.
2. **Alert:** the score crosses a threshold (e.g. z = 3), timed by GDELT ingestion. Each alert is tied to the news incident driving it; a new incident while the score is already high raises a new alert.
3. **Match:** an alert from 14 days before to 1 day after a disruption start. If several qualify, the closest one sets the lead time (conservative); the earliest is reported as an upper bound.
4. **Metrics:** event precision (alerts with an ACLED, EM-DAT or GDACS event nearby), impact precision (alerts followed by a disruption), recall (overall and for disruptions with a local cause), and median lead time by event type.

**In scope:** local risk within 50 km of each port or chokepoint; ingestion, live scores, alerts, dashboard, news search, backtest, scaling benchmarks. **Out of scope:** non-local causes such as trade policy (a future extension), paid real-time vessel tracking, company-level supplier maps, automated actions. **Phases:** ingest and storage, streaming scores, batch baselines and benchmarks, embeddings and search, backtest and report.

## User Story

- As a **procurement risk manager**, I want an alert when risk at a port my suppliers use jumps, so that I can reroute or pull forward orders before delays hit.
- As a **risk analyst**, I want the news behind each alert grouped into incidents and searchable by meaning, so that I can verify an alert in minutes.
- As the **platform engineer**, I want failed batches to replay from Kafka, so that no 15-minute window is lost.
