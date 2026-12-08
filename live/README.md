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

## Start from a cluster snapshot (Atlas)

After Dataproc publishes to Atlas, copy `.env.example` to `.env` for the first setup and fill in `RISK_MONGO`. Set `RISK_MONGO_DB` there if the published database differs from `gdelt_risk`. Allow the PC's public IP in Atlas Network Access before starting Compose. [Dataproc publish instructions](../dataproc/README.md#step-4-publish-to-mongodb-atlas-for-the-live-machine)

```bash
docker compose --env-file .env --env-file compose/atlas.env up -d --build
```

`init-local` loads the snapshot into Redis and saves its config and cursor in the run volume. The producer catches up from the snapshot and the scorer writes to Atlas. The [dashboard](http://localhost:8000) reads Atlas scores and PortWatch traffic. The Atlas preset starts Kafka and Redis alongside the application. If a local MongoDB container is running from a previous mode, stop it with `docker compose --profile local-mongo stop mongo`.

Use the same environment files to stop and resume a run.

```bash
docker compose --env-file .env --env-file compose/atlas.env stop producer scorer web
docker compose --env-file .env --env-file compose/atlas.env up -d
```

`stop` preserves the volumes. `up -d` reuses the producer cursor and scorer checkpoint. Resuming requires the saved Redis state and any unscored batches in Kafka.

To load a newer snapshot or recover from lost Redis state or a Kafka batch gap, stop the application and give the new run its own directory, Redis prefix, and Kafka topic prefix.

```bash
docker compose --env-file .env --env-file compose/atlas.env stop producer scorer web
mkdir -p live/run/atlas-refresh
RISK_RUN=./live/run/atlas-refresh RISK_REDIS_PREFIX=atlas-refresh: RISK_TOPIC_PREFIX=gdelt_atlas_refresh \
  docker compose --env-file .env --env-file compose/atlas.env up -d
```

Use that same startup command with the custom directory and prefixes for future starts of the refreshed run.

## Running on the real GDELT feed (everything local)

```bash
docker compose --env-file compose/live.env up -d --build
```

`init-local` downloads GDELT and PortWatch into the `live-data` volume and scores the history from `period` in `config_live.yaml`. Completed GDELT days are reused after an interrupted download. For a custom period, set `start` at least 28 days before `end`. The local backfill keeps candidate events for the configured locations. Use the cluster path above for the full historical archive.

The first run on the real feed (2026-12-03) showed that:
- batch stamps can be published before their wall-clock time;
- the translated feed lags the English one, at times by more than an hour;
- files listed in `lastupdate` can still return 404;
- some files arrive minutes late.

That is why batches are published in order with a grace period. With both streams, end-to-end latency was set mostly by GDELT's translated feed, not by this system (about 45 minutes); `config_live.yaml` therefore uses `streams: [english]` (see [docs/design.md](../docs/design.md), section 4, for the trade-off). Late data is filled in by the nightly batch run and snapshot (see [docs/design.md](../docs/design.md), section 4).
