# live: Kafka producer and the real-feed run

English · [中文](README.zh.md)

To run the system, follow [Running the system](../README.md#running-the-system) in the main README; this file explains the producer and the live run.

## producer.py

Each GDELT 15-minute batch is published to the Kafka topic `<prefix>.batches` (one partition, so the order is total) in this order:

1. events of each stream in the config's `streams` (English, translated) as chunk messages, up to 1,500 rows each, gzip-compressed;
2. mentions as chunk messages;
3. one `marker`: `{stamp, global_events, missing, streams}`. The scorer refuses a marker whose `streams` differ from its own config.

Pass `--config` with the scorer's config so both use the same streams (default without it: both).

| Mode | Use |
| --- | --- |
| `live` | Polls `lastupdate.txt` and catches up **in order** from the last batch recorded in `--state`. A batch is published only when all files of the configured streams can be downloaded; a file still missing after `--grace-minutes` (default 45) is recorded as missing. Once GDELT has published the same kind of file for a later batch, the wait shortens to `--skip-grace-minutes` (default 10), so one skipped file no longer holds up every batch behind it |
| `replay --start --end [--pace]` | Sends historical data from `--data` in the same message format, for demos and tests |

## Starting from the cluster's snapshot (Atlas)

After `dataproc/run_publish.sh` on the cluster ([dataproc/README.md](../dataproc/README.md), step 4):

```bash
docker compose up -d
echo "export RISK_MONGO='mongodb+srv://USER:PASSWORD@cluster0.n27g0fr.mongodb.net/'" > .env && chmod 600 .env   # once; .env is git-ignored
source .env
./live/run_live.sh atlas      # snapshot -> Redis, then scorer (writing to Atlas) + producer catching up from T
RISK_CONFIG=live/run/config.yaml .venv/bin/python -m uvicorn serving.api:app --port 8000   # PortWatch comes from Atlas
./live/run_live.sh stop
```

`live/load_snapshot.py` replaces everything under the Redis prefix with the snapshot and writes the cluster's config to `live/run/config.yaml`. The scorer and producer then use exactly the period start (bin numbers), rules, streams and series the cluster used.

**Day to day, the cluster is not needed.** After a stop, a reboot or `docker compose down`:

```bash
source .env && docker compose up -d && ./live/run_live.sh resume
```

`resume` keeps the live state in Redis, which persists in a Docker volume, and continues after the last scored batch. The producer catches up from the GDELT archive: a day off is about 96 batches, a few minutes. Use `atlas` again only to take a newer snapshot from the cluster (refreshed history with late GDELT files, new rules or locations), or if the Redis state is gone (`docker compose down -v`).

## Running on the real GDELT feed (everything local)

```bash
docker compose up -d
export RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data
.venv/bin/python slice_red_sea/fetch_filter.py events && .venv/bin/python slice_red_sea/fetch_filter.py mentions
.venv/bin/python common/portwatch.py
unset RISK_CONFIG RISK_DATA
./live/run_live.sh local    # batch -> snapshot -> scorer (every 30 s) + producer (checks every 60 s)
./live/run_live.sh stop
```

`period` in `config_live.yaml` is the history used for the warm start; `start` must be at least 28 days before `end`. The live config covers all 10 locations, so its download box is the whole world: a local backfill keeps every event (about 1 GB per month on disk). For more than a few weeks, use the cluster path above.

The first run on the real feed (2026-12-03) showed that:
- batch stamps can be published before their wall-clock time;
- the translated feed lags the English one, at times by more than an hour;
- files listed in `lastupdate` can still return 404;
- some files arrive minutes late.

That is why batches are published in order with a grace period. With both streams, end-to-end latency was set mostly by GDELT's translated feed, not by this system (about 45 minutes); `config_live.yaml` therefore uses `streams: [english]` (see [docs/design.md](../docs/design.md), section 4, for the trade-off). Late data is filled in by the nightly batch run and snapshot (see [docs/design.md](../docs/design.md), section 4).
