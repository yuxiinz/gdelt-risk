"""Refresh the PortWatch daily traffic in MongoDB (collection `traffic`, read by the dashboard).

PortWatch publishes new days about once a week, while a full publish (run_publish.sh) re-scores
the whole period. This script only re-fetches PortWatch for the locations and period of the
currently published snapshot, up to today, and upserts the `traffic` documents. Scores, alerts
and the snapshot are untouched. It needs no Spark, so it runs anywhere with internet and pymongo;
on the cluster it is the `portwatch` task of the task queue (common/tasks.py).

    RISK_MONGO='mongodb+srv://...' python3 dataproc/refresh_portwatch.py
"""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common import portwatch, score_store  # noqa: E402
from common.config import dump_config, resolve  # noqa: E402


def refresh(db) -> int:
    meta = db.snapshot_meta.find_one({"_id": "current"})
    if meta is None:
        raise RuntimeError("no published snapshot in MongoDB; run a publish first")
    config = resolve(yaml.safe_load(meta["config_yaml"]))
    config["period"]["portwatch_end"] = datetime.now(timezone.utc).date().isoformat()
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "config.yaml"
        dump_config(config, path)
        portwatch.run(path, Path(tmp))
        return score_store.publish_traffic(str(Path(tmp) / "portwatch_daily.parquet"), db)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mongo", default=os.environ.get("RISK_MONGO"), help="default: $RISK_MONGO")
    parser.add_argument("--mongo-db", default=os.environ.get("RISK_MONGO_DB", score_store.DEFAULT_MONGO_DB))
    args = parser.parse_args()
    if not args.mongo:
        sys.exit("export RISK_MONGO (the Atlas connection string) first")
    from pymongo import MongoClient
    client = MongoClient(args.mongo)
    try:
        n = refresh(client[args.mongo_db])
    except RuntimeError as err:
        sys.exit(str(err))
    finally:
        client.close()
    print(f"traffic: {n} location-days upserted into {args.mongo_db}.traffic")


if __name__ == "__main__":
    main()
