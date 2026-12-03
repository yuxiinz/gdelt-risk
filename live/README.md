# live: Kafka producer and the real-feed run

English · [中文](README.zh.md)

## producer.py

Each GDELT 15-minute batch is published to the Kafka topic `<prefix>.batches` (one partition, so the order is total) in this order:

1. events of each stream in the config's `streams` (English, translated) as chunk messages, up to 1,500 rows each, gzip-compressed;
2. mentions as chunk messages;
3. one `marker`: `{stamp, global_events, missing, streams}`. The scorer refuses a marker whose `streams` differ from its own config.

Pass `--config` with the scorer's config so both use the same streams (default without it: both).

| Mode | Use |
| --- | --- |
| `live` | Polls `lastupdate.txt` and catches up **in order** from the last batch recorded in `--state`. A batch is published only when all files of the configured streams can be downloaded; a file still missing after `--grace-minutes` (default 45) is recorded as missing |
| `replay --start --end [--pace]` | Sends historical data from `--data` in the same message format, for demos and tests |

## Running on the real GDELT feed

```bash
docker compose up -d
export RISK_CONFIG=live/config_live.yaml RISK_DATA=live/data
.venv/bin/python slice_red_sea/fetch_filter.py events && .venv/bin/python slice_red_sea/fetch_filter.py mentions
.venv/bin/python slice_red_sea/portwatch_labels.py
unset RISK_CONFIG RISK_DATA
./live/run_live.sh          # batch -> snapshot -> scorer (every 30 s) + producer (checks every 60 s)
./live/run_live.sh stop
```

`period` in `config_live.yaml` is the history used for the warm start; `start` must be at least 28 days before `end`.

The first run on the real feed (2026-12-03) showed that:
- batch stamps can be published before their wall-clock time;
- the translated feed lags the English one, at times by more than an hour;
- files listed in `lastupdate` can still return 404;
- some files arrive minutes late.

That is why batches are published in order with a grace period. With both streams, end-to-end latency was set mostly by GDELT's translated feed, not by this system (about 45 minutes); `config_live.yaml` therefore uses `streams: [english]` (see [docs/design.md](../docs/design.md), section 4, for the trade-off). Late data is filled in by the nightly batch run and snapshot (see [docs/design.md](../docs/design.md), section 4).
