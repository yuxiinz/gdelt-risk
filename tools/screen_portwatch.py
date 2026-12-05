"""Screen candidate locations with PortWatch alone: how many traffic disruptions each had, and
whether the data is complete. Used to pick the platform's locations (no GDELT needed).

    .venv/bin/python tools/screen_portwatch.py --start 2022-01-01 [--end 2026-12-03]
        -> docs/location_screening/portwatch_<start>_<end>.csv (one row per location)
           docs/location_screening/episodes_<start>_<end>.csv  (one row per disruption)
           and a summary table on stdout

Chokepoints (all 28 in PortWatch) are labelled with the case study's rules (slice_red_sea/config.yaml,
`disruption`). Ports report daily port calls, small and noisy counts, so they use PORT_RULES:
a 7-day mean at most 60% of the baseline for at least 5 days.
"""

from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests
import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common.portwatch import URL, fetch, label  # noqa: E402

PORT_RULES = {"smooth_days": 7, "min_days": 5, "drop_ratio": 0.6}
# Ports with a known event in 2022-2026, plus two busy ports as quiet controls.
PORTS = {
    "port103": "Baltimore (bridge collapse 2024-03)",
    "port815": "New York-New Jersey (East Coast strike 2024-10)",
    "port1170": "Savannah (strike 2024-10, Hurricane Helene 2024-09)",
    "port481": "Houston (Hurricane Beryl 2024-07)",
    "port843": "Odessa (war from 2022-02)",
    "port1188": "Shanghai (lockdown 2022-04)",
    "port664": "Los Angeles-Long Beach",
    "port435": "Haifa (war from 2023-10)",
    "port18": "Hudaydah (Red Sea)",
    "port1114": "Rotterdam (control)",
    "port1201": "Singapore (control)",
}


def chokepoints() -> dict[str, str]:
    params = {"where": "1=1", "outFields": "portid,portname", "returnDistinctValues": "true",
              "returnGeometry": "false", "f": "json"}
    payload = requests.get(URL, params=params, timeout=60).json()
    found = {f["attributes"]["portid"]: f["attributes"]["portname"] for f in payload["features"]}
    return dict(sorted(found.items(), key=lambda kv: int(kv[0].removeprefix("chokepoint"))))


def screen(portid: str, name: str, start: date, end: date, rules: dict) -> tuple[dict, list[dict]]:
    # labels need baseline_weeks of history before the window
    raw = fetch(portid, str(start - timedelta(weeks=rules["baseline_weeks"] + 2)), str(end))
    window = pd.date_range(start, end, freq="D")
    row = {"portid": portid, "name": name, "kind": "port" if portid.startswith("port") else "chokepoint"}
    if raw.empty:
        return {**row, "days_with_data": 0, "coverage_pct": 0.0}, []
    labelled, episodes = label(raw, rules)
    inside = labelled[(labelled["date"] >= window[0]) & (labelled["date"] <= window[-1])]
    episodes = [e for e in episodes if start <= e["start"] <= end]
    daily = inside["n_total"].astype(float)
    row.update({
        "days_with_data": int(daily.notna().sum()),
        "coverage_pct": round(100 * daily.notna().sum() / len(window), 1),
        "median_daily": float(daily.median()),
        "zero_days_pct": round(100 * float((daily == 0).mean()), 1),
        "disruptions": len(episodes),
        "longest_days": max((e["days"] for e in episodes), default=0),
        "deepest_ratio": min((e["min_ratio"] for e in episodes), default=None),
        "first_disruption": str(episodes[0]["start"]) if episodes else "",
    })
    return row, [{"portid": portid, "name": name, **e} for e in episodes]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", default="2022-01-01")
    parser.add_argument("--end", default=str(datetime.now(timezone.utc).date()))
    parser.add_argument("--out", type=Path, default=ROOT / "docs" / "location_screening")
    args = parser.parse_args()
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    rules = yaml.safe_load((ROOT / "common" / "rules.yaml").read_text())["disruption"]

    rows, episodes = [], []
    candidates = [(pid, name, rules) for pid, name in chokepoints().items()]
    candidates += [(pid, name, {**rules, **PORT_RULES}) for pid, name in PORTS.items()]
    for portid, name, location_rules in candidates:
        row, found = screen(portid, name, start, end, location_rules)
        rows.append(row)
        episodes.extend(found)
        print(f"{portid:13s} {name[:40]:40s} {row.get('disruptions', 0):3d} disruptions, "
              f"coverage {row['coverage_pct']}%", file=sys.stderr)

    args.out.mkdir(parents=True, exist_ok=True)
    table = pd.DataFrame(rows)
    table.to_csv(args.out / f"portwatch_{start}_{end}.csv", index=False)
    pd.DataFrame(episodes).to_csv(args.out / f"episodes_{start}_{end}.csv", index=False)
    with pd.option_context("display.width", 200, "display.max_columns", 20):
        print(table.sort_values(["kind", "disruptions"], ascending=[True, False]).to_string(index=False))


if __name__ == "__main__":
    main()
