"""Check whether a MongoDB account (e.g. the one the course gave us) can host the project's data.

    RISK_MONGO='mongodb+srv://USER:PASSWORD@HOST/' .venv/bin/python serving/check_mongo.py

Put the connection string in the environment (never in a file that goes into git).
Reports: can we connect, server version, which databases we may use, whether we can
create a database of our own, a write / read / index / delete round trip with documents
shaped like ours, round-trip latency, and storage used vs. a typical free-tier limit.
Everything it writes goes into a scratch collection that is dropped at the end.
"""

from __future__ import annotations

import os
import sys
import time
from datetime import datetime, timedelta

from pymongo import MongoClient
from pymongo.errors import PyMongoError

FREE_TIER_MB = 512   # MongoDB Atlas M0; ask the course if their server has another limit


def main() -> None:
    uri = os.environ.get("RISK_MONGO")
    if not uri:
        sys.exit("Set RISK_MONGO to the connection string first.")
    db_name = os.environ.get("RISK_MONGO_DB", "gdelt_risk_check")
    client = MongoClient(uri, serverSelectionTimeoutMS=8000)
    try:
        began = time.time()
        info = client.server_info()
        print(f"connected: MongoDB {info.get('version')} ({1000 * (time.time() - began):.0f} ms)")
    except PyMongoError as error:
        sys.exit(f"cannot connect: {type(error).__name__}: {error}\n"
                 "Check the password, that the account is still active, and (for Atlas) that this "
                 "machine's IP is in the project's Network Access list.")

    try:
        names = client.list_database_names()
        print(f"databases visible to this account: {names}")
    except PyMongoError as error:
        print(f"cannot list databases ({type(error).__name__}); the account may be limited to one database")

    db = client[db_name]
    coll = db["_connectivity_check"]
    try:
        t0 = datetime(2023, 12, 1)
        docs = [{"location_id": "test", "loc_variant": "gazetteer", "signal": "incident",
                 "time": t0 + timedelta(minutes=15 * i), "S": 1.0, "n_events": 1, "factor": 1.0,
                 "S_norm": 1.0, "mu": 0.5, "sigma": 0.7, "z": 0.7, "level_pct": 50.0} for i in range(1000)]
        began = time.time()
        coll.insert_many(docs)
        write_ms = 1000 * (time.time() - began)
        coll.create_index([("location_id", 1), ("loc_variant", 1), ("signal", 1), ("time", 1)], unique=True)
        began = time.time()
        n = coll.count_documents({"location_id": "test", "time": {"$gte": t0}})
        read_ms = 1000 * (time.time() - began)
        stats = db.command("collstats", coll.name)
        per_doc = stats.get("size", 0) / max(1, stats.get("count", 1))
        print(f"write 1000 score documents: {write_ms:.0f} ms; indexed range read of {n}: {read_ms:.0f} ms")
        print(f"about {per_doc:.0f} bytes per score document (+ index)")
        series_year = 96 * 365 * per_doc / 1e6
        print(f"=> one series for one year at 15-minute resolution: about {series_year:.0f} MB; "
              f"a {FREE_TIER_MB} MB free tier holds about {FREE_TIER_MB / series_year:.0f} series-years")
        coll.drop()
        print(f"OK: can create, write, index, read and drop in database '{db_name}'")
    except PyMongoError as error:
        print(f"write test failed in database '{db_name}': {type(error).__name__}: {error}\n"
              "Try RISK_MONGO_DB=<the database name the course assigned>.")
    try:
        used = client[db_name].command("dbstats")
        print(f"database '{db_name}' now uses {used.get('storageSize', 0) / 1e6:.1f} MB")
    except PyMongoError:
        pass


if __name__ == "__main__":
    main()
