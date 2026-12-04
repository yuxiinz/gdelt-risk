"""Pull daily PortWatch traffic for the configured locations and label disruptions.

Chokepoints (portwatch_id "chokepointN") report daily transits; ports ("portN") report daily port
calls, used in the same column `n_total`. Port-call counts are small and noisy, so a location can
override any `disruption` setting under its own `disruption:` key (e.g. a longer smoothing).

Disruption (from config.disruption): the smoothed daily transit count is at most
drop_ratio x baseline for at least min_days consecutive days. The baseline is the
mean of the same weekday over the previous baseline_weeks weeks, skipping days
already inside a disruption so a long outage does not become the new normal.

Writes data/portwatch_daily.parquet and data/disruptions.csv.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import requests
import yaml  # noqa: F401  (kept for callers that import it from here)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.config import load_config  # noqa: E402

ROOT = Path(__file__).resolve().parent
# RISK_DATA / RISK_CONFIG let the same script fill another data set (e.g. the live run).
DATA = Path(os.environ.get("RISK_DATA", ROOT / "data"))
CONFIG_PATH = Path(os.environ.get("RISK_CONFIG", ROOT / "config.yaml"))
SERVICE = "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/{}/FeatureServer/0/query"
URL = SERVICE.format("Daily_Chokepoints_Data")
PORTS_URL = SERVICE.format("Daily_Ports_Data")
# ports: daily port calls stand in for transits, so both kinds share the columns downstream
PORT_FIELDS = {"portcalls": "n_total", "portcalls_container": "n_container", "portcalls_tanker": "n_tanker"}


def fetch(portid: str, start: str, end: str) -> pd.DataFrame:
    is_port = portid.startswith("port")
    url = PORTS_URL if is_port else URL
    fields = ("date,portid,portname," + ",".join(PORT_FIELDS) if is_port
              else "date,portid,portname,n_total,n_container,n_tanker,capacity")
    rows, offset = [], 0
    while True:
        params = {
            "where": f"portid='{portid}' AND date >= '{start}' AND date <= '{end}'",
            "outFields": fields,
            "returnGeometry": "false", "orderByFields": "date", "resultOffset": offset,
            "resultRecordCount": 1000, "f": "json",
        }
        payload = requests.get(url, params=params, timeout=60).json()
        if "error" in payload:
            raise RuntimeError(payload["error"])
        batch = [feature["attributes"] for feature in payload["features"]]
        rows.extend(batch)
        if not payload.get("exceededTransferLimit") or not batch:
            break
        offset += len(batch)
    frame = pd.DataFrame(rows).rename(columns=PORT_FIELDS if is_port else {})
    if frame.empty:
        return pd.DataFrame(columns=["date", "portid", "portname", "n_total"])
    if pd.api.types.is_numeric_dtype(frame["date"]):
        frame["date"] = pd.to_datetime(frame["date"], unit="ms")
    frame["date"] = pd.to_datetime(frame["date"]).dt.tz_localize(None).dt.normalize()
    return frame.sort_values("date").reset_index(drop=True)


def label(frame: pd.DataFrame, rules: dict) -> tuple[pd.DataFrame, list[dict]]:
    """Add baseline / below / disrupted columns and return disruption episodes."""
    series = frame.set_index("date")["n_total"].asfreq("D")
    smooth = series.rolling(rules["smooth_days"], min_periods=rules["smooth_days"]).mean()
    baseline = pd.Series(np.nan, index=series.index)
    disrupted = pd.Series(False, index=series.index)
    run_start, run_len = None, 0
    weeks = rules["baseline_weeks"]
    for day in series.index:
        history = [day - pd.Timedelta(weeks=w) for w in range(1, weeks + 1)]
        usable = [series.get(h) for h in history
                  if h in series.index and not disrupted.get(h, False) and pd.notna(series.get(h))]
        if len(usable) >= weeks // 2:
            baseline[day] = float(np.mean(usable))
        below = pd.notna(baseline[day]) and pd.notna(smooth[day]) and smooth[day] <= rules["drop_ratio"] * baseline[day]
        if below:
            run_start = day if run_len == 0 else run_start
            run_len += 1
            if run_len >= rules["min_days"]:
                disrupted[run_start:day] = True
        else:
            run_len = 0
    out = frame.set_index("date").join(
        pd.DataFrame({"smooth": smooth, "baseline": baseline, "disrupted": disrupted})).reset_index()
    episodes = []
    flags = out["disrupted"].to_numpy()
    for i, flag in enumerate(flags):
        if flag and (i == 0 or not flags[i - 1]):
            j = i
            while j + 1 < len(flags) and flags[j + 1]:
                j += 1
            episodes.append({"start": out["date"][i].date(), "end": out["date"][j].date(),
                             "min_ratio": round(float((out["smooth"][i:j + 1] / out["baseline"][i:j + 1]).min()), 2)})
    merged: list[dict] = []
    for episode in episodes:
        if merged and (episode["start"] - merged[-1]["end"]).days - 1 <= rules["merge_gap_days"]:
            merged[-1]["end"] = episode["end"]
            merged[-1]["min_ratio"] = min(merged[-1]["min_ratio"], episode["min_ratio"])
        else:
            merged.append(dict(episode))
    for episode in merged:
        episode["days"] = (episode["end"] - episode["start"]).days + 1
    return out, merged


def main() -> None:
    config = load_config(CONFIG_PATH)
    period, rules = config["period"], config["disruption"]
    frames, episodes = [], []
    for location in config["locations"]:
        raw = fetch(location["portwatch_id"], period["portwatch_start"], period["portwatch_end"])
        labelled, found = label(raw, {**rules, **location.get("disruption", {})})
        labelled["location_id"] = location["id"]
        frames.append(labelled)
        for episode in found:
            episodes.append({"location_id": location["id"], **episode})
        print(f"{location['id']}: {len(raw)} days, {len(found)} disruptions")
        for episode in found:
            print(f"   {episode}")
    DATA.mkdir(exist_ok=True)
    pd.concat(frames, ignore_index=True).to_parquet(DATA / "portwatch_daily.parquet", index=False)
    pd.DataFrame(episodes, columns=["location_id", "start", "end", "min_ratio", "days"]).to_csv(
        DATA / "disruptions.csv", index=False)   # header even without episodes (scorers parse it)


if __name__ == "__main__":
    main()
