"""Scoring logic shared by the pandas slice, the Spark batch job and the live scorer.

Two layers:

* Step functions (`day_baseline`, `level_pct`, `alert_step`, `global_reference`,
  `round_signal`) compute ONE decision from data available at that moment. The
  live scorer calls them once per 15-minute batch.
* Series functions (`add_baseline`, `find_alerts`, `global_factor`) loop the same
  step functions over a whole history. The pandas slice and the Spark job (via
  groupBy().applyInPandas()) call these.

Because both layers share the step functions, live and batch results can only
differ if their inputs differ, which is what tests/ checks.

Rules v2 makes every definition causal (uses only data available at time t):
the global volume reference is a trailing median, incident weight is fixed by the
incident's first event, and URL de-duplication has a finite horizon.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

SIGNAL_DECIMALS = 9   # S and S_norm are rounded so summation order cannot change results


def haversine_km(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 6371.0 * 2 * np.arcsin(np.sqrt(a))


def round_signal(values):
    """Round S / S_norm. Spark, pandas and the live scorer add the same terms in different
    orders (differences ~1e-16); rounding makes ties and thresholds behave identically."""
    return np.round(values, SIGNAL_DECIMALS)


def normalise(s_raw, factor):
    """Round the raw signal and divide by the global-volume factor. Returns (S, S_norm)."""
    s = round_signal(np.asarray(s_raw, dtype=float))
    return s, round_signal(s / np.asarray(factor, dtype=float))


# ---------------------------------------------------------------- step functions

def global_reference(prior_rolling: np.ndarray) -> float:
    """Reference global volume for a day: median of the trailing 24 h global event counts
    over the previous baseline_days. Returns NaN when there is no history yet."""
    return float(np.median(prior_rolling)) if len(prior_rolling) else float("nan")


def scale_factor(rolling, reference: float):
    """Divide trailing volume by daily reference median; falls back to 1.0 when reference is NaN or <= 0."""
    if np.isnan(reference) or reference <= 0:
        return np.ones_like(rolling, dtype=float) if isinstance(rolling, np.ndarray) else 1.0
    return rolling / reference


def day_baseline(values: np.ndarray, times: np.ndarray, day: np.datetime64, first: np.datetime64,
                 rules: dict) -> dict | None:
    """What the nightly job computes at 00:00 UTC of `day` from the S_norm history.

    Returns None during warm-up. Otherwise mu / sigma (median and 1.4826 x MAD of the
    previous baseline_days, excluding the last baseline_exclude_hours) and `history`,
    the sorted rounded values used for the long-run level percentile.
    """
    lookback = pd.Timedelta(days=rules["baseline_days"]).to_timedelta64()
    exclude = pd.Timedelta(hours=rules["baseline_exclude_hours"]).to_timedelta64()
    if day - lookback < first:
        return None
    sample = values[(times >= day - lookback) & (times < day - exclude)]
    mu = float(np.median(sample))
    mad = float(np.median(np.abs(sample - mu)))
    history = np.sort(np.round(values[times < day - exclude], SIGNAL_DECIMALS))
    return {"mu": mu, "sigma": max(1.4826 * mad, rules["sigma_floor"]), "history": history}


def level_pct(history: np.ndarray, values) -> np.ndarray:
    """Long-run level: percentile of values among all earlier history (mid-rank for ties).
    Unlike z, it does not decay when high risk persists."""
    values = np.round(np.asarray(values, dtype=float), SIGNAL_DECIMALS)
    lo = np.searchsorted(history, values, side="left")
    hi = np.searchsorted(history, values, side="right")
    return 100.0 * (lo + hi) / 2 / len(history)


def alert_step(armed: bool, z: float, n_events: int, rules: dict, level: float | None = None) -> tuple[bool, bool]:
    """Hysteresis. Returns (fire, armed_after): fire when armed and z >= alert_z with
    enough events; re-arm only after z falls below alert_rearm_z.
    Optional rules["alert_min_level"] (a candidate rule, evaluated in backtests only) also requires
    the long-run level to be at least that percentile; while it is not, the series stays armed."""
    min_level = rules.get("alert_min_level")
    level_ok = min_level is None or (level is not None and not np.isnan(level) and level >= min_level)
    if armed and z >= rules["alert_z"] and n_events >= rules["alert_min_events"] and level_ok:
        return True, False
    if not armed and z < rules["alert_rearm_z"]:
        return False, True
    return False, armed


# ---------------------------------------------------------------- series functions

def global_factor(rows_per_bin: np.ndarray, times: np.ndarray, window: int, rules: dict) -> np.ndarray:
    """Normalisation factor per 15-minute bin: trailing 24 h global event count divided by
    that day's reference (trailing median), floored at 0.25. Factor is 1 on the first day."""
    rolling = pd.Series(rows_per_bin, dtype=float).rolling(window, min_periods=1).sum().to_numpy()
    times = np.asarray(times, dtype="datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    lookback = pd.Timedelta(days=rules["baseline_days"]).to_timedelta64()
    factor = np.ones(len(rolling))
    for day in np.unique(days):
        rows = days == day
        reference = global_reference(rolling[(times >= day - lookback) & (times < day)])
        factor[rows] = scale_factor(rolling[rows], reference)
    return np.maximum(factor, 0.25)


def add_baseline(frame: pd.DataFrame, rules: dict) -> pd.DataFrame:
    """Apply the nightly baseline and level to a whole series (sorted by time)."""
    frame = frame.copy()
    values = frame["S_norm"].to_numpy(dtype=float)
    times = frame["time"].to_numpy(dtype="datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    mu = np.full(len(frame), np.nan)
    sigma = np.full(len(frame), np.nan)
    level = np.full(len(frame), np.nan)
    for day in np.unique(days):
        stats = day_baseline(values, times, day, times[0], rules)
        if stats is None:
            continue
        rows = days == day
        mu[rows], sigma[rows] = stats["mu"], stats["sigma"]
        level[rows] = level_pct(stats["history"], values[rows])
    frame["mu"], frame["sigma"] = mu, sigma
    frame["z"] = (frame["S_norm"] - frame["mu"]) / frame["sigma"]
    frame["level_pct"] = level
    return frame


def find_alerts(frame: pd.DataFrame, rules: dict) -> pd.DataFrame:
    """Run alert_step over a whole series (sorted by time)."""
    alerts, armed = [], True
    for row in frame.itertuples(index=False):
        fire, armed = alert_step(armed, row.z, row.n_events, rules, row.level_pct)
        if fire:
            alerts.append({"time": row.time, "z": round(row.z, 2), "S": round(row.S, 2),
                           "n_events": row.n_events, "level_pct": round(row.level_pct, 1)})
    return pd.DataFrame(alerts, columns=["time", "z", "S", "n_events", "level_pct"])


def evaluate(alerts: pd.DataFrame, disruptions: pd.DataFrame, cfg: dict, quiet_until: str | None = None) -> dict:
    """Case-study summary: lead times for the FIRST disruption under each match window (days before
    onset), and alerts before `quiet_until` (a known quiet period; run config key). The full backtest
    over every disruption, with precision, recall and baselines, is common/evaluation.py."""
    after = pd.Timedelta(days=cfg["match_after_days"])
    result = {"alerts": len(alerts)}
    start = pd.Timestamp(disruptions["start"].iloc[0]) if len(disruptions) else None
    result["disruption_start"] = start.date() if start is not None else None
    for days in cfg["match_windows_days"]:
        closest = earliest = None
        if start is not None:
            hit = alerts[(alerts["time"] >= start - pd.Timedelta(days=days)) & (alerts["time"] < start + after)]
            if len(hit):
                lead = (start - hit["time"]).dt.total_seconds() / 86400
                closest, earliest = round(float(lead.min()), 1), round(float(lead.max()), 1)
        result[f"lead_closest_{days}d"] = closest
        result[f"lead_earliest_{days}d"] = earliest
    widest = max(cfg["match_windows_days"])
    result[f"unmatched_before_{widest}d"] = (int((alerts["time"] < start - pd.Timedelta(days=widest)).sum())
                                              if start is not None else len(alerts))
    result["alerts_in_quiet_period"] = (int((alerts["time"] < pd.Timestamp(quiet_until)).sum())
                                        if quiet_until else None)
    return result
