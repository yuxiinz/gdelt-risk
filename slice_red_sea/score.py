"""Compute S, baseline, z, alerts and lead times for every location x variant.

Location variants (how an event is tied to a location):
  circle   city/landmark geocode within radius_km of the location point
  region   city/landmark geocode inside region_bbox
  region+country   region, plus country-level geocodes in country_fallback
  gazetteer  circle, plus named features in feature_ids (e.g. "Red Sea (general)")

Signal variants (what S measures over the trailing 24 h window):
  incident   sum over incidents of s_i * ln(1 + distinct URLs), incident = same
             location + CAMEO root, events chained when <= incident_gap_hours apart
  event      same, but each GDELT event is its own incident
  count      number of distinct relevant URLs (naive comparator, no weights)

Availability time of a mention is the 15-minute batch it was published in, so
every value at time t uses only data that existed at t. The baseline is rebuilt
once a day at 00:00 UTC from the previous baseline_days of normalised S,
excluding the last 24 h (the "nightly job"), using median and 1.4826 x MAD.

Outputs in data/results/: scores.parquet, alerts.csv, summary.csv,
relevant_events.parquet.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.config import load_config as resolve_config  # noqa: E402
from common.gdelt import config_streams  # noqa: E402
from common.score_store import VARIANTS  # noqa: E402
from common.scoring import (add_baseline, evaluate, find_alerts, global_factor,  # noqa: E402
                            haversine_km, normalise)

ROOT = Path(__file__).resolve().parent
# RISK_DATA points the reference at another candidate set (as in fetch_filter.py).
DATA = Path(os.environ.get("RISK_DATA", ROOT / "data"))
OUT = DATA / "results"
BIN = pd.Timedelta(minutes=15)


def load_config(path: Path) -> dict:
    return resolve_config(path)


def period_filter(period: dict, streams: list[str]) -> list[tuple]:
    """Only batches inside the period, from the configured streams, are inputs,
    like a live system started at period start."""
    lo = period["start"].replace("-", "") + "000000"
    hi = (pd.Timestamp(period["end"]) + pd.Timedelta(days=1)).strftime("%Y%m%d%H%M%S")
    return [("batch", ">=", lo), ("batch", "<", hi), ("stream", "in", streams)]


def load_events(rules: dict, period: dict, streams: list[str]) -> pd.DataFrame:
    events = pd.read_parquet(DATA / "candidates" / "events", filters=period_filter(period, streams))
    return prepare_events(events, rules)


def prepare_events(events: pd.DataFrame, rules: dict) -> pd.DataFrame:
    """Raw GDELT event rows -> typed columns, CAMEO weight, old-event filter, one row per event
    (also used by serving/api.py to explain alerts from downloaded GDELT files)."""
    events = events.copy()
    events["stream"] = events["stream"].astype(str)
    events["event_id"] = pd.to_numeric(events["GLOBALEVENTID"], errors="coerce").astype("int64")
    events["lat"] = pd.to_numeric(events["ActionGeo_Lat"], errors="coerce")
    events["lon"] = pd.to_numeric(events["ActionGeo_Long"], errors="coerce")
    events["geo_type"] = pd.to_numeric(events["ActionGeo_Type"], errors="coerce")
    events["added"] = pd.to_datetime(events["DATEADDED"], format="%Y%m%d%H%M%S")
    weights = {str(k): float(v) for k, v in rules["root_weights"].items()}
    overrides = {str(k): float(v) for k, v in rules["event_code_overrides"].items()}
    events["weight"] = events["EventRootCode"].map(weights)
    override = events["EventCode"].map(overrides)
    events["weight"] = override.fillna(events["weight"])
    # Drop events GDELT dates well before the article (retrospectives, old events resurfacing).
    event_date = pd.to_datetime(events["SQLDATE"], format="%Y%m%d", errors="coerce")
    age = (events["added"].dt.normalize() - event_date).dt.days
    events = events[age.isna() | (age <= rules["max_event_age_days"])]
    return events.drop_duplicates("event_id")


def assign_locations(events: pd.DataFrame, config: dict) -> pd.DataFrame:
    """Return one row per (event, location, location_variant) for relevant-category events."""
    rules = config["rules"]
    relevant = events[events["weight"].notna()]
    parts = []
    if not relevant.empty:
        city = relevant["geo_type"].isin(rules["city_geo_types"])
        for loc in config["locations"]:
            dist = haversine_km(relevant["lat"], relevant["lon"], loc["lat"], loc["lon"])
            box = loc["region_bbox"]
            in_box = relevant["lat"].between(*box["lat"]) & relevant["lon"].between(*box["lon"])
            country = relevant["geo_type"].eq(1) & relevant["ActionGeo_CountryCode"].isin(loc.get("country_fallback", []))
            named = relevant["ActionGeo_FeatureID"].isin([str(f) for f in loc.get("feature_ids", [])])
            masks = {
                "circle": city & (dist <= loc["radius_km"]),
                "gazetteer": (city & (dist <= loc["radius_km"])) | named,
                "region": city & in_box,
                "region+country": (city & in_box) | country,
            }
            for variant, mask in masks.items():
                part = relevant.loc[mask].copy()
                if part.empty:
                    continue
                part["location_id"] = loc["id"]
                part["loc_variant"] = variant
                parts.append(part)
    if not parts:
        return relevant.iloc[0:0].assign(location_id=pd.Series(dtype=str), loc_variant=pd.Series(dtype=str))
    return pd.concat(parts, ignore_index=True)


def incident_key(tied: pd.DataFrame, rules: dict) -> pd.Series:
    """location|variant|CAMEO root[|ACTOR1~ACTOR2]: the part of an incident id before '#seq'
    (same string as batch/score_spark.assign_incidents and stream/state.py)."""
    key = tied["location_id"].astype(str) + "|" + tied["loc_variant"].astype(str) + "|" + tied["EventRootCode"].astype(str)
    if "actors" in rules["incident_key"]:
        pair = tied[["Actor1Code", "Actor2Code"]].fillna("").apply(lambda r: "~".join(sorted(r)), axis=1)
        key = key + "|" + pair
    return key


def assign_incidents(tied: pd.DataFrame, rules: dict) -> pd.DataFrame:
    """Chain events sharing the incident key (location, variant, CAMEO root, optionally
    the actor pair) when consecutive events are <= incident_gap_hours apart.

    Adds `incident` and `incident_weight`, the weight of the incident's FIRST event
    (rules v2: a later event must not change the weight of earlier windows)."""
    if tied.empty:
        return tied.assign(incident=pd.Series(dtype="int64"), incident_weight=pd.Series(dtype="float64"))
    tied = tied.assign(_key=incident_key(tied, rules)).sort_values(["_key", "added", "event_id"])
    key = tied["_key"]
    new_key = key.ne(key.shift())
    gap = tied["added"].diff() > pd.Timedelta(hours=rules["incident_gap_hours"])
    tied["incident"] = (new_key | gap).cumsum()
    tied["incident_weight"] = tied.groupby("incident")["weight"].transform("first")
    return tied.drop(columns="_key").sort_index()


def new_sightings(frame: pd.DataFrame, unit: list[str], horizon_bins: int) -> pd.DataFrame:
    """Sightings of (unit, url) that count as new: never seen before, or last seen more
    than horizon_bins earlier (rules v2: finite de-duplication horizon)."""
    seen = frame[[*unit, "url", "bin"]].drop_duplicates().sort_values([*unit, "url", "bin"])
    previous = seen.groupby([*unit, "url"])["bin"].shift()
    return seen[previous.isna() | (seen["bin"] - previous > horizon_bins)]


def window_counts(keys: np.ndarray, bins: np.ndarray, n_bins: int, window: int) -> pd.DataFrame:
    """For unique (key, first bin) pairs, count pairs per key in every trailing window.

    Returns rows (key, bin, n) where n = number of pairs with first bin in (bin - window, bin].
    """
    pairs = pd.DataFrame({"key": keys, "bin": bins}).groupby(["key", "bin"]).size().rename("n").reset_index()
    offsets = np.arange(window)
    expanded_key = np.repeat(pairs["key"].to_numpy(), window)
    expanded_bin = (pairs["bin"].to_numpy()[:, None] + offsets[None, :]).ravel()
    expanded_n = np.repeat(pairs["n"].to_numpy(), window)
    keep = expanded_bin < n_bins
    frame = pd.DataFrame({"key": expanded_key[keep], "bin": expanded_bin[keep], "n": expanded_n[keep]})
    return frame.groupby(["key", "bin"], sort=False)["n"].sum().reset_index()


def build_signals(tied: pd.DataFrame, mentions: pd.DataFrame, grid: pd.DatetimeIndex, rules: dict,
                  location_ids: list[str] | None = None) -> pd.DataFrame:
    """Return S per (location, loc_variant, signal variant, bin) plus distinct-event counts."""
    n_bins, window = len(grid), int(pd.Timedelta(hours=rules["window_hours"]) / BIN)
    start = grid[0]
    horizon = rules["url_dedupe_days"] * 96
    m = mentions.merge(tied[["event_id", "location_id", "loc_variant", "incident", "weight", "incident_weight",
                             "added"]], on="event_id")
    # rules v2: a mention counts only if its event was already known and is not too old
    age = m["available"] - m["added"]
    m = m[(age >= pd.Timedelta(0)) & (age <= pd.Timedelta(days=rules["event_registry_days"]))]
    m["bin"] = ((m["available"] - start) // BIN).astype("int64")
    m = m[(m["bin"] >= 0) & (m["bin"] < n_bins)]
    group_cols = ["location_id", "loc_variant"]
    groups = {k: g for k, g in m.groupby(group_cols)}
    pairs = ([(lid, var) for lid in location_ids for var in VARIANTS] if location_ids else list(groups))
    zeros = np.zeros(n_bins, dtype=float)
    zero_n = np.zeros(n_bins, dtype=int)
    out = []
    for location_id, loc_variant in pairs:
        g = groups.get((location_id, loc_variant))
        if g is None or g.empty:
            series = {"incident": zeros, "event": zeros, "count": zeros}
            n_events = zero_n
        else:
            series = {}
            # incident and event variants: distinct URLs per unit, first appearance only
            for signal, unit, weight_col in (("incident", "incident", "incident_weight"), ("event", "event_id", "weight")):
                first = new_sightings(g, [unit], horizon)
                counts = window_counts(first[unit].to_numpy(), first["bin"].to_numpy(), n_bins, window)
                weight = g.groupby(unit)[weight_col].first()
                counts["c"] = counts["key"].map(weight).to_numpy() * np.log1p(counts["n"].to_numpy())
                series[signal] = np.bincount(counts["bin"], weights=counts["c"], minlength=n_bins)
            first_url = new_sightings(g, [], horizon)
            url_counts = window_counts(np.zeros(len(first_url), dtype=np.int64), first_url["bin"].to_numpy(), n_bins, window)
            series["count"] = np.bincount(url_counts["bin"], weights=url_counts["n"], minlength=n_bins)
            # distinct relevant events with >= 1 mention in the window (alert guard)
            event_bins = g[["event_id", "bin"]].drop_duplicates()
            active = window_counts(event_bins["event_id"].to_numpy(), event_bins["bin"].to_numpy(), n_bins, window)
            n_events = np.bincount(active["bin"], minlength=n_bins)
        for signal, values in series.items():
            out.append(pd.DataFrame({
                "location_id": location_id, "loc_variant": loc_variant, "signal": signal,
                "time": grid, "S": values, "n_events": n_events,
            }))
    return pd.concat(out, ignore_index=True)


def global_rows_per_bin(grid: pd.DatetimeIndex, streams: list[str]) -> np.ndarray:
    counts = pd.read_parquet(DATA / "counts" / "events", filters=[("stream", "in", streams)])
    counts = counts[counts["rows"] > 0]
    counts["time"] = pd.to_datetime(counts["batch"], format="%Y%m%d%H%M%S")
    return counts.groupby("time")["rows"].sum().reindex(grid, fill_value=0).to_numpy()


def main() -> None:
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, default=ROOT / "config.yaml")
    parser.add_argument("--out", type=Path, default=OUT)
    args = parser.parse_args()
    config = load_config(args.config)
    rules = config["rules"]
    out = args.out
    out.mkdir(parents=True, exist_ok=True)

    streams = config_streams(config)
    events = load_events(rules, config["period"], streams)
    tied = assign_locations(events, config)
    tied = assign_incidents(tied, rules)
    tied.to_parquet(out / "relevant_events.parquet", index=False)
    print(tied.groupby(["location_id", "loc_variant"]).agg(events=("event_id", "size"), incidents=("incident", "nunique")))

    mentions = pd.read_parquet(DATA / "candidates" / "mentions", columns=["GLOBALEVENTID", "MentionIdentifier", "batch"],
                               filters=period_filter(config["period"], streams))
    mentions = pd.DataFrame({
        "event_id": pd.to_numeric(mentions["GLOBALEVENTID"], errors="coerce").astype("int64"),
        "url": mentions["MentionIdentifier"],
        "available": pd.to_datetime(mentions["batch"], format="%Y%m%d%H%M%S"),
    })
    period = config["period"]
    grid = pd.date_range(period["start"], pd.Timestamp(period["end"]) + pd.Timedelta(days=1), freq=BIN, inclusive="left")
    signals = build_signals(tied, mentions, grid, rules, [loc["id"] for loc in config["locations"]])

    window = int(pd.Timedelta(hours=rules["window_hours"]) / BIN)
    factor = global_factor(global_rows_per_bin(grid, streams), grid.to_numpy(), window, rules)
    scored, alert_rows, summary = [], [], []
    disruptions = pd.read_csv(DATA / "disruptions.csv", parse_dates=["start", "end"])
    for key, frame in signals.groupby(["location_id", "loc_variant", "signal"], sort=False):
        frame = frame.sort_values("time").reset_index(drop=True)
        frame["S"], frame["S_norm"] = normalise(frame["S"].to_numpy(), factor)
        frame = add_baseline(frame, rules)
        alerts = find_alerts(frame, rules)
        location_id, loc_variant, signal = key
        alerts[["location_id", "loc_variant", "signal"]] = list(key)
        scored.append(frame)
        alert_rows.append(alerts)
        mine = disruptions[disruptions["location_id"] == location_id].sort_values("start")
        summary.append({"location_id": location_id, "loc_variant": loc_variant, "signal": signal,
                        **evaluate(alerts, mine, config["disruption"], config.get("quiet_until"))})
    pd.concat(scored, ignore_index=True).to_parquet(out / "scores.parquet", index=False)
    alerts_out = pd.concat(alert_rows, ignore_index=True) if alert_rows else pd.DataFrame(
        columns=["time", "z", "S", "n_events", "level_pct", "location_id", "loc_variant", "signal"])
    alerts_out.to_csv(out / "alerts.csv", index=False)
    summary = pd.DataFrame(summary)
    summary.to_csv(out / "summary.csv", index=False)
    with pd.option_context("display.width", 200, "display.max_columns", 20):
        print(summary)


if __name__ == "__main__":
    main()
