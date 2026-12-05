"""Download GDACS natural-hazard events (tropical cyclones, earthquakes, floods, volcanoes, droughts)
for the backtest: an alert that coincides with a hazard near the location is "explained" even when
PortWatch shows no traffic drop (common/evaluation.py, class "hazard").

    .venv/bin/python tools/fetch_gdacs.py --start 2022-01-01 --end 2026-12-03 --out <dir>/gdacs.csv

One row per event (the highest alert level over its episodes): event_type, event_id, name,
alert_level, start, end, lat, lon, countries. GDACS gives one representative point per event; the
evaluation matches it to a location by a per-type radius (config evaluation.hazard_radius_km).
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import requests

URL = "https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH"
TYPES = ("TC", "EQ", "FL", "VO", "DR")
# Alert levels downloaded per type: those config evaluation.hazard_min_alert can use. Green tropical
# cyclones matter to shipping; green earthquakes are thousands a year and rarely do, so they are skipped.
LEVEL_QUERY = {"TC": "Green;Orange;Red", "EQ": "Orange;Red", "FL": "Orange;Red", "VO": "Orange;Red", "DR": "Orange;Red"}
LEVELS = {"Green": 0, "Orange": 1, "Red": 2}
PAGE = 100   # GDACS returns at most 100 events per page


def fetch_year(session: requests.Session, event_type: str, year: int, end: date) -> list[dict]:
    rows, page = [], 1
    last = min(date(year, 12, 31), end)
    while True:
        params = {"eventlist": event_type, "fromdate": f"{year}-01-01", "todate": str(last),
                  "alertlevel": LEVEL_QUERY[event_type], "pagenumber": page}
        for attempt in range(3):
            try:
                response = session.get(URL, params=params, timeout=90)
                response.raise_for_status()
                if not response.text.strip():
                    payload = {"features": []}
                else:
                    payload = response.json()
                    if not isinstance(payload, dict) or not isinstance(payload.get("features"), list):
                        raise requests.RequestException("unexpected GDACS payload without features list")
                break
            except (requests.RequestException, ValueError):
                if attempt == 2:
                    raise
                time.sleep(5)
        features = payload["features"]
        for f in features:
            p, (lon, lat) = f["properties"], f["geometry"]["coordinates"][:2]
            rows.append({"event_type": p["eventtype"], "event_id": p["eventid"], "name": p.get("name", ""),
                         "alert_level": p.get("alertlevel", "Green"), "start": p["fromdate"][:19],
                         "end": p["todate"][:19], "lat": lat, "lon": lon, "countries": p.get("country", "")})
        if len(features) < PAGE:
            return rows
        page += 1


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", default="2022-01-01")
    parser.add_argument("--end", default=str(datetime.now(timezone.utc).date()))
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    session = requests.Session()
    rows = []
    for event_type in TYPES:
        for year in range(start.year, end.year + 1):
            found = fetch_year(session, event_type, year, end)
            rows.extend(found)
            print(f"{event_type} {year}: {len(found)} events", file=sys.stderr)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    cols = ["event_type", "event_id", "name", "alert_level", "start", "end", "lat", "lon", "countries"]
    if not rows:
        pd.DataFrame(columns=cols).to_csv(args.out, index=False)
        print(f"wrote 0 events to {args.out}", file=sys.stderr)
        return
    frame = pd.DataFrame(rows)
    frame = frame[(pd.to_datetime(frame["end"]) >= pd.Timestamp(start))]
    # one row per event: the highest alert level and the widest time span over its episodes
    frame["_level"] = frame["alert_level"].map(LEVELS).fillna(0)
    frame = (frame.sort_values("_level").groupby(["event_type", "event_id"], as_index=False)
             .agg(name=("name", "last"), alert_level=("alert_level", "last"), start=("start", "min"),
                  end=("end", "max"), lat=("lat", "last"), lon=("lon", "last"), countries=("countries", "last")))
    frame.sort_values("start").to_csv(args.out, index=False)
    print(f"wrote {len(frame)} events to {args.out}", file=sys.stderr)


if __name__ == "__main__":
    main()
