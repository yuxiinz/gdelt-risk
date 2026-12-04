"""Backtest evaluation (common/evaluation.py) and the candidate alert rule, on hand-made inputs
whose answers are known. No data, no services."""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common import evaluation as ev  # noqa: E402
from common.config import load_config  # noqa: E402
from common.scoring import evaluate, find_alerts  # noqa: E402

CFG = load_config(ROOT / "slice_red_sea" / "config.yaml")["evaluation"]
LOC = {"id": "x", "lat": 0.0, "lon": 0.0}
PERIOD = {"start": "2024-01-01", "end": "2024-12-31"}     # evaluated from 2024-01-29 (28-day warm-up)


def ns(*stamps):
    return ev._ns(list(stamps))


def test_classes_and_priority():
    starts, ends = ns("2024-06-10"), ns("2024-06-20")
    h_start, h_end = ns("2024-03-05"), ns("2024-03-06")
    times = ns("2024-05-20",    # 21 days before onset: lead (30-day window)
               "2024-06-10 12:00",  # half a day after onset: still lead (after_days = 1)
               "2024-06-15",    # inside the disruption: during
               "2024-03-04",    # within 2 days before a hazard: hazard
               "2024-04-01")    # nothing: false
    classes = ev.classify(times, starts, ends, h_start, h_end, 30, CFG)
    assert [ev.CLASSES[c] for c in classes] == ["lead", "lead", "during", "hazard", "false"]
    # with a 14-day window the 21-day-early alert is no longer a warning
    assert ev.CLASSES[ev.classify(times[:1], starts, ends, h_start, h_end, 14, CFG)[0]] == "false"


def test_warnings_lead_times():
    warn = ev.warnings(ns("2024-05-20", "2024-06-05", "2024-07-30"), ns("2024-06-10", "2024-09-01"), 30, CFG)
    assert warn["warned"].tolist() == [True, False]
    assert warn.loc[0, "lead_earliest_days"] == 21.0 and warn.loc[0, "lead_closest_days"] == 5.0


def test_evaluate_all_counts_recall_and_series_without_alerts():
    alerts = pd.DataFrame({"location_id": "x", "loc_variant": "circle", "signal": "incident", "rule": "z3",
                           "time": pd.to_datetime(["2024-05-20", "2024-06-15", "2024-08-01"])})
    disruptions = pd.DataFrame({"location_id": "x", "start": pd.to_datetime(["2024-06-10", "2024-10-01"]),
                                "end": pd.to_datetime(["2024-06-20", "2024-10-05"])})
    cfg = {**CFG, "splits": {}, "windows_days": [30], "random_trials": 20}
    metrics, classified, warned = ev.evaluate_all(alerts, disruptions, None, [LOC],
                                                  [("circle", "incident"), ("circle", "count")], ["z3"], PERIOD, cfg)
    row = metrics[(metrics["location_id"] == "x") & (metrics["signal"] == "incident")].iloc[0]
    assert (row["alerts"], row["lead"], row["during"], row["false"]) == (3, 1, 1, 1)
    assert (row["disruptions"], row["warned"], row["recall"]) == (2, 1, 0.5)
    assert row["precision_warning"] == round(1 / 3, 3) and row["precision_impact"] == round(2 / 3, 3)
    assert row["lead_earliest_median_days"] == 21.0
    silent = metrics[(metrics["location_id"] == "x") & (metrics["signal"] == "count")].iloc[0]
    assert silent["alerts"] == 0 and silent["recall"] == 0.0 and pd.isna(silent["precision_warning"])
    pooled = metrics[metrics["location_id"] == "ALL"]
    assert set(pooled["signal"]) == {"incident", "count"}
    assert classified["class"].tolist() == ["lead", "during", "false"]
    assert warned[warned["signal"] == "incident"]["warned"].tolist() == [True, False]


def test_random_baseline_is_chance_level():
    """Random alerts warn of a disruption about as often as the window covers the year."""
    starts, ends = ns("2024-06-10"), ns("2024-06-12")
    region = (ns("2024-01-29")[0], ns("2025-01-01")[0])
    rng = np.random.default_rng(1)
    expected = ev.random_expectation(10, region, starts, ends, np.zeros(0, "int64"), np.zeros(0, "int64"),
                                     30, {**CFG, "random_trials": 400}, rng)
    days = (region[1] - region[0]) / ev.DAY_NS
    assert expected["lead"] / 10 == pytest.approx(31 / days, abs=0.03)     # window + after day, per alert
    assert 0 < expected["warned"] < 1


def test_splits_and_warmup():
    regions = ev.split_regions({"start": "2024-11-01", "end": "2025-03-31"}, CFG)
    lo, hi = (pd.Timestamp(v) for v in regions["all"])
    assert lo == pd.Timestamp("2024-11-29") and hi == pd.Timestamp("2025-04-01")
    assert pd.Timestamp(regions["tune"][1]) == pd.Timestamp("2025-01-01")
    assert pd.Timestamp(regions["test"][0]) == pd.Timestamp("2025-01-01")


def test_hazards_near_filters_by_radius_and_level():
    events = pd.DataFrame({"event_type": ["TC", "TC", "EQ", "EQ"], "name": ["near", "far", "small", "big"],
                           "alert_level": ["Green", "Red", "Green", "Orange"], "start": "2024-03-01",
                           "end": "2024-03-02", "lat": [3.0, 9.0, 1.0, 1.0], "lon": 0.0})
    assert ev.hazards_near(events, LOC, CFG)["name"].tolist() == ["near", "big"]


def test_candidate_rule_waits_for_the_long_run_level():
    rules = load_config(ROOT / "slice_red_sea" / "config.yaml")["rules"]
    frame = pd.DataFrame({"time": pd.date_range("2024-01-01", periods=5, freq="15min"),
                          "z": [1.0, 3.5, 3.6, 3.4, 1.0], "S": 1.0, "n_events": 5,
                          "level_pct": [50.0, 60.0, 95.0, 96.0, 50.0]})
    assert find_alerts(frame, rules)["time"].tolist() == [frame["time"][1]]           # live rule: first crossing
    candidate = find_alerts(frame, {**rules, "alert_min_level": 90})
    assert candidate["time"].tolist() == [frame["time"][2]]                           # waits for level >= 90
    assert find_alerts(frame.assign(level_pct=50.0), {**rules, "alert_min_level": 90}).empty


def test_case_study_summary_quiet_period_is_configurable():
    alerts = pd.DataFrame({"time": pd.to_datetime(["2023-09-01", "2023-12-01"])})
    disruptions = pd.DataFrame({"start": pd.to_datetime(["2023-12-19"])})
    dis_cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")["disruption"]
    assert evaluate(alerts, disruptions, dis_cfg, "2023-10-07")["alerts_in_quiet_period"] == 1
    assert evaluate(alerts, disruptions, dis_cfg)["alerts_in_quiet_period"] is None
