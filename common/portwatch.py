"""Pull daily PortWatch traffic for the configured locations and label disruptions.

Chokepoints (portwatch_id "chokepointN") report daily transits; ports ("portN") report daily port
calls, used in the same column `n_total`. Port-call counts are small and noisy, so a location can
override any `disruption` setting under its own `disruption:` key (e.g. a longer smoothing or
`baseline_mode: yoy` for gradual multi-month declines such as the Panama drought).

Writes portwatch_daily.parquet and disruptions.csv into RISK_DATA (or --out).
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import requests
import yaml  # noqa: F401  (kept for callers that import it from here)

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common.config import load_config  # noqa: E402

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


def _yoy_baseline(day: pd.Timestamp, series: pd.Series, disrupted: pd.Series, weeks: int) -> float | None:
    """Same-weekday baseline from ~1 year earlier (52 weeks), walking back by whole years if a
    multi-year outage covered that prior window."""
    first = series.index[0]
    half = weeks // 2
    for year in range(1, 5):
        center = 52 * year
        if day - pd.Timedelta(weeks=center - half) < first:
            break
        history = [day - pd.Timedelta(weeks=w) for w in range(center - half, center - half + weeks)]
        usable = [series.get(h) for h in history
                  if h in series.index and not disrupted.get(h, False) and pd.notna(series.get(h))]
        if len(usable) >= half:
            return float(np.mean(usable))
    return None


def label(frame: pd.DataFrame, rules: dict) -> tuple[pd.DataFrame, list[dict]]:
    """Add baseline / below / disrupted columns and return disruption episodes."""
    series = frame.set_index("date")["n_total"].asfreq("D")
    smooth = series.rolling(rules["smooth_days"], min_periods=rules["smooth_days"]).mean()
    baseline = pd.Series(np.nan, index=series.index)
    disrupted = pd.Series(False, index=series.index)
    run_start, run_len = None, 0
    weeks = rules["baseline_weeks"]
    yoy = rules.get("baseline_mode") == "yoy"
    for day in series.index:
        if yoy:
            val = _yoy_baseline(day, series, disrupted, weeks)
            if val is not None:
                baseline[day] = val
        else:
            history = [day - pd.Timedelta(weeks=w) for w in range(1, weeks + 1)]
            usable = [series.get(h) for h in history
                      if h in series.index and not disrupted.get(h, False) and pd.notna(series.get(h))]
            if len(usable) >= weeks // 2:
                baseline[day] = float(np.mean(usable))
        below = (pd.notna(baseline[day]) and baseline[day] > 0
                 and pd.notna(smooth[day]) and smooth[day] <= rules["drop_ratio"] * baseline[day])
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
    flags = disrupted.to_numpy()
    cal_dates = series.index
    smooth_vals = smooth.to_numpy()
    base_vals = baseline.to_numpy()
    for i, flag in enumerate(flags):
        if flag and (i == 0 or not flags[i - 1]):
            j = i
            while j + 1 < len(flags) and flags[j + 1]:
                j += 1
            ratios = smooth_vals[i:j + 1] / base_vals[i:j + 1]
            valid = ratios[~np.isnan(ratios)]
            episodes.append({"start": cal_dates[i].date(), "end": cal_dates[j].date(),
                             "min_ratio": round(float(valid.min()), 2) if len(valid) else None})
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


def effective_portwatch_start(config: dict) -> str:
    """Extend portwatch_start backward when a location needs a longer baseline warm-up (e.g. yoy)."""
    period, rules = config["period"], config["disruption"]
    configured = datetime.strptime(period.get("portwatch_start", period["start"]), "%Y-%m-%d").date()
    period_start = datetime.strptime(period["start"], "%Y-%m-%d").date()
    needed_weeks = 0
    for loc in config["locations"]:
        loc_rules = {**rules, **loc.get("disruption", {})}
        if loc_rules.get("baseline_mode") == "yoy":
            needed_weeks = max(needed_weeks, 62)
        else:
            needed_weeks = max(needed_weeks, int(loc_rules.get("baseline_weeks", 12)) + 2)
    auto_start = period_start - timedelta(weeks=needed_weeks)
    return min(configured, auto_start).isoformat()


_effective_portwatch_start = effective_portwatch_start


def run(config_path: Path, data_dir: Path) -> None:
    config = load_config(config_path)
    period, rules = config["period"], config["disruption"]
    pw_start = effective_portwatch_start(config)
    configured_start = period.get("portwatch_start", period["start"])
    pw_end = period.get("portwatch_end") or datetime.now(timezone.utc).date().isoformat()
    if pw_start < configured_start:
        print(f"Extending portwatch_start {configured_start} -> {pw_start} for baseline history")
    frames, episodes = [], []
    for location in config["locations"]:
        raw = fetch(location["portwatch_id"], pw_start, pw_end)
        labelled, found = label(raw, {**rules, **location.get("disruption", {})})
        labelled["location_id"] = location["id"]
        frames.append(labelled)
        for episode in found:
            episodes.append({"location_id": location["id"], **episode})
        print(f"{location['id']}: {len(raw)} days, {len(found)} disruptions")
        if len(labelled) and labelled["baseline"].notna().sum() == 0:
            print(f"   WARNING: 0 valid baseline days (insufficient history before {pw_end})")
        for episode in found:
            print(f"   {episode}")
    data_dir.mkdir(parents=True, exist_ok=True)
    pd.concat(frames, ignore_index=True).to_parquet(data_dir / "portwatch_daily.parquet", index=False)
    pd.DataFrame(episodes, columns=["location_id", "start", "end", "min_ratio", "days"]).to_csv(
        data_dir / "disruptions.csv", index=False)   # header even without episodes (scorers parse it)


def main() -> None:
    default_config = ROOT / "live" / "config_live.yaml"
    default_data = ROOT / "live" / "data"
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, default=Path(os.environ.get("RISK_CONFIG", default_config)))
    parser.add_argument("--out", type=Path, default=Path(os.environ.get("RISK_DATA", default_data)))
    args = parser.parse_args()
    run(args.config, args.out)


if __name__ == "__main__":
    main()
