"""Backtest evaluation: alerts against PortWatch disruptions and GDACS hazards, for every location.

Pure pandas / numpy on small inputs (alerts x disruptions x hazards), shared by the Spark job
(batch/evaluate_spark.py) and the tests. Settings come from config `evaluation` (common/rules.yaml).

Definitions, for one series (location x variant x signal), one alert rule, one split, one window W:

  region       the evaluated days: the split intersected with [period start + warm-up, period end]
  disruption   a PortWatch disruption episode whose onset falls in the region
  warned       some alert at time t with  onset - W <= t < onset + after   (after = 1 day)
  lead time    onset - t, for the earliest and for the closest such alert

  each alert in the region gets exactly one class, in this order:
    lead     a disruption onset follows within W days (the warning the platform is for)
    during   it falls inside an ongoing disruption (impact, not a warning)
    hazard   a GDACS natural hazard near the location covers it (explained, no traffic drop)
    false    none of these

  recall               warned disruptions / disruptions
  precision_warning    lead / alerts
  precision_impact     (lead + during) / alerts
  precision_event      (lead + during + hazard) / alerts
  false_per_30d        false alerts per 30 days of region

Random baseline: the same number of alerts at uniformly random times in the region, classified
the same way, averaged over `random_trials`. Its expected counts pool across locations like the
real ones. The plain article-count signal (signal = "count") is the second baseline.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

DAY_NS = 86_400 * 10**9
CLASSES = ("false", "hazard", "during", "lead")      # index = class code
COUNT_KEYS = ("alerts", "lead", "during", "hazard", "false", "disruptions", "warned")


def _ns(values) -> np.ndarray:
    """Timestamps (datetimes or ISO 8601 strings with or without a time) as int64 nanoseconds."""
    values = pd.Series(values, dtype="object")
    parsed = pd.to_datetime(values, format="ISO8601") if len(values) else pd.to_datetime(values)
    return parsed.to_numpy(dtype="datetime64[ns]").astype("int64")


def haversine_km(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 6371.0 * 2 * np.arcsin(np.sqrt(a))


def hazards_near(events: pd.DataFrame, location: dict, cfg: dict) -> pd.DataFrame:
    """GDACS events within the per-type radius of a location, at or above the per-type alert level."""
    if events is None or events.empty:
        return pd.DataFrame(columns=["event_type", "name", "alert_level", "start", "end", "distance_km"])
    levels = {"Green": 0, "Orange": 1, "Red": 2}
    radius = events["event_type"].map(cfg["hazard_radius_km"])
    minimum = events["event_type"].map({k: levels[v] for k, v in cfg["hazard_min_alert"].items()})
    distance = haversine_km(location["lat"], location["lon"], events["lat"], events["lon"])
    keep = radius.notna() & (distance <= radius) & (events["alert_level"].map(levels) >= minimum)
    return events.loc[keep].assign(distance_km=distance[keep].round(0))


def classify(times: np.ndarray, starts: np.ndarray, ends: np.ndarray, h_starts: np.ndarray, h_ends: np.ndarray,
             window_days: float, cfg: dict, ongoing_starts: np.ndarray | None = None,
             ongoing_ends: np.ndarray | None = None) -> np.ndarray:
    """Class code (index into CLASSES) of each alert time. All inputs are int64 nanoseconds."""
    t = times[:, None]
    w, after = int(window_days * DAY_NS), int(cfg["after_days"] * DAY_NS)
    pre, post = (int(d * DAY_NS) for d in cfg["hazard_window_days"])
    o_starts = starts if ongoing_starts is None else ongoing_starts
    o_ends = ends if ongoing_ends is None else ongoing_ends
    lead = ((t >= starts - w) & (t < starts + after)).any(axis=1) if len(starts) else np.zeros(len(times), bool)
    during = ((t >= o_starts + after) & (t <= o_ends + DAY_NS)).any(axis=1) if len(o_starts) else np.zeros(len(times), bool)
    hazard = ((t >= h_starts - pre) & (t <= h_ends + post)).any(axis=1) if len(h_starts) else np.zeros(len(times), bool)
    return np.select([lead, during, hazard], [3, 2, 1], 0)


def warnings(times: np.ndarray, starts: np.ndarray, window_days: float, cfg: dict) -> pd.DataFrame:
    """Per disruption: warned or not, earliest and closest lead in days."""
    w, after = int(window_days * DAY_NS), int(cfg["after_days"] * DAY_NS)
    rows = []
    for s in starts:
        hit = times[(times >= s - w) & (times < s + after)]
        rows.append({"warned": bool(len(hit)),
                     "lead_earliest_days": round((s - hit.min()) / DAY_NS, 1) if len(hit) else np.nan,
                     "lead_closest_days": round((s - hit.max()) / DAY_NS, 1) if len(hit) else np.nan})
    if not rows:
        return pd.DataFrame({"warned": pd.Series(dtype="bool"),
                             "lead_earliest_days": pd.Series(dtype="float64"),
                             "lead_closest_days": pd.Series(dtype="float64")})
    return pd.DataFrame(rows).astype({"warned": "bool", "lead_earliest_days": "float64", "lead_closest_days": "float64"})


def counts(classes: np.ndarray, warned: np.ndarray) -> dict:
    return {"alerts": len(classes), "lead": int((classes == 3).sum()), "during": int((classes == 2).sum()),
            "hazard": int((classes == 1).sum()), "false": int((classes == 0).sum()),
            "disruptions": len(warned), "warned": int(np.sum(warned))}


def ratios(c: dict, region_days: float) -> dict:
    def share(numerator, denominator):
        return round(numerator / denominator, 3) if denominator else None
    return {"recall": share(c["warned"], c["disruptions"]),
            "precision_warning": share(c["lead"], c["alerts"]),
            "precision_impact": share(c["lead"] + c["during"], c["alerts"]),
            "precision_event": share(c["lead"] + c["during"] + c["hazard"], c["alerts"]),
            "false_per_30d": round(30 * c["false"] / region_days, 2) if region_days else None}


def segments(lo: int, hi: int, excluded: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """[lo, hi) minus the excluded intervals, as sorted [start, end) pieces (int64 ns)."""
    pieces = [(lo, hi)]
    for ex_lo, ex_hi in excluded:
        pieces = [p for a, b in pieces for p in ((a, min(b, ex_lo)), (max(a, ex_hi), b)) if p[1] > p[0]]
    return pieces


def in_segments(times: np.ndarray, pieces: list[tuple[int, int]]) -> np.ndarray:
    mask = np.zeros(len(times), dtype=bool)
    for a, b in pieces:
        mask |= (times >= a) & (times < b)
    return mask


def excluded_periods(cfg: dict) -> list[tuple[int, int]]:
    """Config evaluation.exclude_periods ({start, end} inclusive dates) as int64 ns [start, end + 1 day)."""
    return [(int(pd.Timestamp(p["start"]).value), int((pd.Timestamp(p["end"]) + pd.Timedelta(days=1)).value))
            for p in cfg.get("exclude_periods", [])]


def outage_periods(missing_share: pd.Series, cfg: dict, recovery_days: int) -> list[dict]:
    """Exclude periods derived from the counts table: runs of consecutive days whose share of GDELT
    files missing upstream is >= evaluation.outage_min_missing_share (default 0.5), each extended by
    recovery_days (the baseline window) while the baseline recovers. missing_share: indexed by day."""
    share = missing_share.sort_index()
    days = pd.to_datetime(share.index[share.to_numpy() >= cfg.get("outage_min_missing_share", 0.5)])
    runs: list[list[pd.Timestamp]] = []
    for day in days:
        if runs and day - runs[-1][1] <= pd.Timedelta(days=1):
            runs[-1][1] = day
        else:
            runs.append([day, day])
    return [{"start": f"{a:%Y-%m-%d}", "end": f"{b + pd.Timedelta(days=recovery_days):%Y-%m-%d}",
             "reason": f"GDELT files missing upstream {a:%Y-%m-%d}..{b:%Y-%m-%d} (counts table), "
                       f"plus {recovery_days} days of baseline recovery"} for a, b in runs]


def random_expectation(n_alerts: int, region, starts, ends, h_starts, h_ends,
                       window_days: float, cfg: dict, rng: np.random.Generator,
                       ongoing_starts=None, ongoing_ends=None) -> dict:
    """Expected counts for n_alerts alerts at uniformly random times in the region: one [lo, hi)
    interval, or a list of pieces (the region minus excluded periods)."""
    pieces = [region] if isinstance(region, tuple) else list(region)
    offsets = np.cumsum([0] + [b - a for a, b in pieces])
    trials = cfg["random_trials"]
    totals = dict.fromkeys(COUNT_KEYS, 0.0)
    for _ in range(trials):
        u = rng.integers(0, offsets[-1], size=n_alerts) if offsets[-1] > 0 else np.zeros(0, "int64")
        piece = np.searchsorted(offsets, u, side="right") - 1
        times = np.sort(np.array([pieces[i][0] for i in piece], dtype="int64") + (u - offsets[piece]))
        classes = classify(times, starts, ends, h_starts, h_ends, window_days, cfg,
                           ongoing_starts=ongoing_starts, ongoing_ends=ongoing_ends)
        warned = warnings(times, starts, window_days, cfg)["warned"].to_numpy() if len(starts) else np.zeros(0)
        for key, value in counts(classes, warned).items():
            totals[key] += value
    return {k: v / trials for k, v in totals.items()}


def split_regions(period: dict, cfg: dict) -> dict[str, tuple[int, int]]:
    """Evaluated region of each split, int64 ns [start, end), after the baseline warm-up."""
    first = pd.Timestamp(period["start"]) + pd.Timedelta(days=cfg["warmup_days"])
    last = pd.Timestamp(period["end"]) + pd.Timedelta(days=1)
    regions = {"all": (first, last)}
    for name, (lo, hi) in cfg.get("splits", {}).items():
        lo = max(first, pd.Timestamp(lo)) if lo else first
        hi = min(last, pd.Timestamp(hi) + pd.Timedelta(days=1)) if hi else last
        regions[name] = (lo, hi)
    return {k: (int(lo.value), int(hi.value)) for k, (lo, hi) in regions.items() if hi - lo >= pd.Timedelta(days=1)}


def evaluate_all(alerts: pd.DataFrame, disruptions: pd.DataFrame, hazards: pd.DataFrame | None,
                 locations: list[dict], series: list[tuple[str, str]], rules: list[str], period: dict, cfg: dict):
    """alerts: location_id, loc_variant, signal, rule, time. disruptions: location_id, start, end.
    hazards: GDACS events (tools/fetch_gdacs.py) or None. series: (loc_variant, signal) pairs and
    rules: rule-variant names to evaluate; a combination without alerts is evaluated too (recall 0).
    Returns (metrics, classified alerts, disruptions with warnings): metrics has one row per
    location (plus location_id "ALL", pooled) x variant x signal x rule x split x window."""
    rng = np.random.default_rng(cfg["random_seed"])
    regions = split_regions(period, cfg)
    excluded = excluded_periods(cfg)
    alerts = alerts.copy()
    alerts["t"] = _ns(alerts["time"])
    rows, classified, warned_rows = [], [], []
    by_location = {loc["id"]: loc for loc in locations}
    combos = [(variant, signal, rule) for variant, signal in series for rule in rules]
    all_lo, all_hi = regions.get("all", (None, None))
    for loc_id, loc in by_location.items():
        dis = disruptions[disruptions["location_id"] == loc_id]
        d_start, d_end = _ns(dis["start"]), _ns(dis["end"])
        hz = hazards_near(hazards, loc, cfg)
        h_start, h_end = _ns(hz["start"]), _ns(hz["end"])
        for variant, signal, rule in combos:
            mine = alerts[(alerts["location_id"] == loc_id) & (alerts["loc_variant"] == variant)
                          & (alerts["signal"] == signal) & (alerts["rule"] == rule)].sort_values("t")
            for split, (lo, hi) in regions.items():
                pieces = segments(lo, hi, excluded)
                times = mine["t"].to_numpy()
                times = times[in_segments(times, pieces)]
                # Disruptions that started earlier and remain active inside [lo, hi) still explain
                # ongoing ("during") alerts, without leaking future onsets into `starts`.
                ongoing = (d_start < hi) & (d_end + DAY_NS >= lo)
                o_starts, o_ends = d_start[ongoing], d_end[ongoing]
                region_days = sum(b - a for a, b in pieces) / DAY_NS
                for window in cfg["windows_days"]:
                    w_ns = int(window * DAY_NS)
                    # A disruption whose warning window overlaps an excluded period or an earlier split
                    # could not have been fully warned inside this split alone.
                    blind = [(ex_lo, ex_hi + w_ns) for ex_lo, ex_hi in excluded]
                    split_lo_onset = lo + w_ns if (all_lo is not None and lo > all_lo) else lo
                    in_split = (d_start >= split_lo_onset) & (d_start < hi) & ~in_segments(d_start, blind)
                    starts, ends = d_start[in_split], d_end[in_split]
                    # Forward boundary: if another split follows (`hi < all_hi`), an alert in `[hi - window, hi)`
                    # can look past `hi`, so trim the alert evaluation window to `hi - window`.
                    if all_hi is not None and hi < all_hi:
                        eval_hi = max(lo, hi - w_ns)
                        eval_pieces = segments(lo, eval_hi, excluded)
                        eval_times = times[in_segments(times, eval_pieces)]
                        eval_days = sum(b - a for a, b in eval_pieces) / DAY_NS
                    else:
                        eval_pieces, eval_times, eval_days = pieces, times, region_days
                    classes = classify(eval_times, starts, ends, h_start, h_end, window, cfg,
                                       ongoing_starts=o_starts, ongoing_ends=o_ends)
                    warn = warnings(times, starts, window, cfg)
                    c = counts(classes, warn["warned"].to_numpy())
                    rand = random_expectation(len(eval_times), eval_pieces, starts, ends, h_start, h_end, window, cfg, rng,
                                              ongoing_starts=o_starts, ongoing_ends=o_ends)
                    key = {"location_id": loc_id, "loc_variant": variant, "signal": signal, "rule": rule,
                           "split": split, "window_days": window}
                    rows.append({**key, **c, "region_days": round(eval_days, 1),
                                 **{f"random_{k}": round(v, 3) for k, v in rand.items() if k not in ("alerts", "disruptions")},
                                 "_leads": warn.dropna()["lead_earliest_days"].tolist(),
                                 "_closest": warn.dropna()["lead_closest_days"].tolist()})
                    if split == "all":
                        classified.append(pd.DataFrame({**key, "time": pd.to_datetime(times),
                                                        "class": [CLASSES[i] for i in classes]}))
                        warned_rows.append(pd.concat([dis[in_split].reset_index(drop=True)[["start", "end"]],
                                                      warn.reset_index(drop=True)], axis=1).assign(**key))
    per_series = pd.DataFrame(rows)
    pooled = (per_series.groupby(["loc_variant", "signal", "rule", "split", "window_days"], as_index=False)
              .agg({**{k: "sum" for k in COUNT_KEYS}, "region_days": "sum",
                    **{c: "sum" for c in per_series.columns if c.startswith("random_")},
                    "_leads": lambda s: sum(s, []), "_closest": lambda s: sum(s, [])})
              .assign(location_id="ALL"))
    metrics = pd.concat([per_series, pooled], ignore_index=True)
    out = []
    for row in metrics.to_dict(orient="records"):
        c = {k: row[k] for k in COUNT_KEYS}
        random_c = {"alerts": row["alerts"], "disruptions": row["disruptions"],
                    **{k: row[f"random_{k}"] for k in COUNT_KEYS if k not in ("alerts", "disruptions")}}
        leads, closest = row.pop("_leads"), row.pop("_closest")
        out.append({**row, **ratios(c, row["region_days"]),
                    "lead_earliest_median_days": float(np.median(leads)) if leads else None,
                    "lead_closest_median_days": float(np.median(closest)) if closest else None,
                    **{f"random_{k}": v for k, v in ratios(random_c, row["region_days"]).items() if k != "false_per_30d"}})
    metrics = pd.DataFrame(out)
    order = ["location_id", "loc_variant", "signal", "rule", "split", "window_days", "alerts", "disruptions",
             "warned", "recall", "random_recall", "precision_warning", "random_precision_warning",
             "precision_impact", "random_precision_impact", "precision_event", "random_precision_event",
             "false_per_30d", "lead_earliest_median_days", "lead_closest_median_days",
             "lead", "during", "hazard", "false", "region_days"]
    metrics = metrics[order + [c for c in metrics.columns if c not in order]]
    classified = pd.concat(classified, ignore_index=True) if classified else pd.DataFrame()
    warned_rows = [w for w in warned_rows if len(w)]
    warned = pd.concat(warned_rows, ignore_index=True) if warned_rows else pd.DataFrame()
    return metrics, classified, warned
