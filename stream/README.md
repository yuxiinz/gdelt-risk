# stream: live scorer

English · [中文](README.zh.md)

`scorer.py` is a Spark Structured Streaming job subscribed to the Kafka topic `<prefix>.batches` (one partition). Each micro-batch:

1. Spark parses the messages and prepares the events with the same `prepare_events` and `assign_locations` used by the batch job;
2. only mentions of registered events are kept;
3. the driver passes the results to `LiveState` in `state.py`, in GDELT timestamp order;
4. once a batch's marker arrives, that batch is scored. Every decision calls `common/scoring.py`.

```bash
.venv/bin/python stream/scorer.py --config <cfg> [--once] [--trigger-seconds 30] \
  [--topic-prefix gdelt] [--redis redis://...] [--redis-prefix risk:] [--mongo mongodb://...] [--mongo-db gdelt_risk]
```

`--once` processes what is already in Kafka and exits; the tests use this mode.

**State** (`state.py`)

| Contents | Store |
| --- | --- |
| Event registry, incident chain state, last bin each (unit, URL) was seen, per-bin new-article counts and active events, global event volume, alert hysteresis state, current ranking (`rank:*`, `current:*`), alert push channel | Redis (prefixed keys) |
| `scores_day` (one document per series per day, 96 slots; see `common/score_store.py`), `alerts` (with evidence, deterministic ids), `batches` (processing time and lag) | MongoDB (`--mongo`, default `$RISK_MONGO`) |

- All expiry checks use **bin numbers** (logical time), so replay and live runs behave identically; Redis TTLs exist only for garbage collection.
- If `bootstrap_until` exists (written by `batch/bootstrap_live.py`), everything up to and including that time is skipped.
- Kafka chunks are marked applied only after they have been processed.

**Known limitation:** if a micro-batch fails partway and is re-run as a whole, some new-article counts can be added twice. Fixing this fully needs each batch's Redis writes in one transaction.

Compose starts the scorer for the [local, Atlas, and Red Sea modes](../docs/design.md#6-cloud-deployment-operations-and-teamwork). Run `up -d` with the same environment settings to resume from the existing Spark checkpoint.

Performance: scoring a 15-minute batch takes 41 ms at the median and 83 ms at p95 in the replay test, and about 40 ms on the real feed against Atlas. Design decisions and the problems found along the way are in [docs/design.md](../docs/design.md).
