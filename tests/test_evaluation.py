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


def test_cross_split_ongoing_disruption_counts_as_during():
    alerts = pd.DataFrame({"location_id": "x", "loc_variant": "circle", "signal": "incident", "rule": "z3",
                           "time": pd.to_datetime(["2025-01-03"])})
    disruptions = pd.DataFrame({"location_id": "x", "start": pd.to_datetime(["2024-12-20"]),
                                "end": pd.to_datetime(["2025-01-10"])})
    cfg = {**CFG, "windows_days": [30], "random_trials": 10}
    metrics, _, _ = ev.evaluate_all(alerts, disruptions, None, [LOC], [("circle", "incident")], ["z3"],
                                    {"start": "2024-01-01", "end": "2025-03-01"}, cfg)
    test_row = metrics[(metrics["location_id"] == "x") & (metrics["split"] == "test")].iloc[0]
    assert test_row["during"] == 1 and test_row["false"] == 0


def test_yoy_baseline_catches_gradual_decline():
    from common.portwatch import label

    dates = pd.date_range("2022-01-01", "2024-06-30", freq="D")
    values = np.full(len(dates), 40.0)
    # Gradual 8-month drought starting 2023-07: drops linearly from 40 to 20
    mask = (dates >= pd.Timestamp("2023-07-01")) & (dates <= pd.Timestamp("2024-03-01"))
    values[mask] = np.linspace(40.0, 20.0, int(mask.sum()))
    frame = pd.DataFrame({"date": dates, "n_total": values})
    rules = {**load_config(ROOT / "slice_red_sea" / "config.yaml")["disruption"]}
    _, rolling_eps = label(frame, rules)
    _, yoy_eps = label(frame, {**rules, "baseline_mode": "yoy"})
    assert len(rolling_eps) == 0
    assert len(yoy_eps) >= 1 and yoy_eps[0]["days"] >= 60


def test_portwatch_auto_extends_start_for_yoy_and_warns_when_short(capsys, monkeypatch, tmp_path):
    from common import portwatch as pw

    cfg = load_config(ROOT / "live" / "config_live.yaml")
    # Even if YAML specifies a short portwatch_start, _effective_portwatch_start extends >=62w before period.start.
    short_cfg = {**cfg, "period": {**cfg["period"], "start": "2026-11-01", "portwatch_start": "2026-09-01"}}
    assert pw._effective_portwatch_start(short_cfg) <= "2025-08-25"

    # When PortWatch returns too few days for any valid baseline, run() prints a clear warning.
    monkeypatch.setattr(pw, "fetch", lambda _pid, _s, _e: pd.DataFrame({
        "date": pd.date_range("2026-11-01", periods=10, freq="D"),
        "n_total": [20.0] * 10, "n_container": [10.0] * 10, "n_tanker": [10.0] * 10,
    }))
    pw.run(ROOT / "live" / "config_live.yaml", tmp_path)
    out = capsys.readouterr().out
    assert "WARNING: 0 valid baseline days" in out


def test_slice_build_signals_zero_pads_quiet_locations():
    from slice_red_sea.score import build_signals

    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    times = pd.date_range("2024-01-01", "2024-01-02", freq="15min", inclusive="left")
    ev = pd.DataFrame({
        "event_id": [1], "location_id": ["bab_el_mandeb"], "loc_variant": ["gazetteer"],
        "added": [pd.Timestamp("2024-01-01 00:00:00")],
        "weight": [2.0], "incident": [1], "incident_weight": [2.0],
    })
    mn = pd.DataFrame({
        "event_id": [1], "url": ["https://example.com/a"],
        "available": [pd.Timestamp("2024-01-01 00:00:00")],
    })
    sig = build_signals(ev, mn, times, cfg["rules"], location_ids=["bab_el_mandeb", "quiet_port"])
    quiet = sig[(sig["location_id"] == "quiet_port") & (sig["loc_variant"] == "gazetteer") & (sig["signal"] == "incident")]
    assert len(quiet) == len(times) and (quiet["S"] == 0.0).all() and (quiet["n_events"] == 0).all()


def test_zero_global_reference_avoids_div_by_zero():
    from common.scoring import global_factor

    rules = load_config(ROOT / "slice_red_sea" / "config.yaml")["rules"]
    times = pd.date_range("2024-01-01", "2024-01-03", freq="15min", inclusive="left")
    rows_per_bin = np.zeros(len(times), dtype=float)
    rows_per_bin[96] = 5.0  # Day 1 all zero -> reference on Day 2 is 0.0, while batch 96 has >0 events
    factor = global_factor(rows_per_bin, times.to_numpy(), int(rules["window_hours"] * 4), rules)
    assert np.isfinite(factor).all() and factor[96] == 1.0


def test_slice_score_main_handles_empty_events_cleanly(tmp_path, monkeypatch):
    import yaml
    from slice_red_sea import score as slice_score
    from common.gdelt import EVENT_KEEP, MENTION_KEEP

    cfg = load_config(ROOT / "slice_red_sea" / "config.yaml")
    cfg["period"] = {"start": "2024-01-01", "end": "2024-01-01", "portwatch_start": "2023-10-01", "portwatch_end": "2024-01-02"}
    cfg["streams"] = ["english"]
    cfg_path = tmp_path / "cfg.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg))

    ev_dir = tmp_path / "candidates" / "events" / "stream=english"
    mn_dir = tmp_path / "candidates" / "mentions" / "stream=english"
    ct_dir = tmp_path / "counts" / "events" / "stream=english"
    for d in (ev_dir, mn_dir, ct_dir):
        d.mkdir(parents=True)
    pd.DataFrame({c: pd.Series(dtype="string") for c in [*EVENT_KEEP, "batch"]}).to_parquet(
        ev_dir / "dt=2024-01-01.parquet", index=False)
    pd.DataFrame({c: pd.Series(dtype="string") for c in [*MENTION_KEEP, "batch"]}).to_parquet(
        mn_dir / "dt=2024-01-01.parquet", index=False)
    pd.DataFrame([{"batch": "20240101000000", "rows": 10, "missing": False}]).to_parquet(
        ct_dir / "dt=2024-01-01.parquet", index=False)
    pd.DataFrame(columns=["location_id", "start", "end", "min_ratio", "days"]).to_csv(
        tmp_path / "disruptions.csv", index=False)

    out_dir = tmp_path / "results"
    monkeypatch.setattr(slice_score, "DATA", tmp_path)
    monkeypatch.setattr(sys, "argv", ["score.py", "--config", str(cfg_path), "--out", str(out_dir)])
    slice_score.main()
    scores = pd.read_parquet(out_dir / "scores.parquet")
    assert len(scores) == len(cfg["locations"]) * 4 * 3 * 96
    assert (scores["S"] == 0.0).all() and (out_dir / "alerts.csv").exists()


def test_evaluate_all_14d_window_independent_of_30d_window():
    # Aug 1-2 excluded: 14d blind window ends Aug 17; 30d blind window covers Aug 20 disruption.
    alerts = pd.DataFrame({"location_id": "x", "loc_variant": "circle", "signal": "incident", "rule": "z3",
                           "time": pd.to_datetime(["2024-08-18"])})
    disruptions = pd.DataFrame({"location_id": "x", "start": pd.to_datetime(["2024-08-20"]),
                                "end": pd.to_datetime(["2024-08-25"])})
    base_cfg = {**CFG, "exclude_periods": [{"start": "2024-08-01", "end": "2024-08-02"}], "random_trials": 5}
    period = {"start": "2024-07-01", "end": "2024-09-10"}
    m14, _, _ = ev.evaluate_all(alerts, disruptions, None, [LOC], [("circle", "incident")], ["z3"],
                                period, {**base_cfg, "windows_days": [14]})
    mboth, _, _ = ev.evaluate_all(alerts, disruptions, None, [LOC], [("circle", "incident")], ["z3"],
                                  period, {**base_cfg, "windows_days": [14, 30]})
    row_single = m14[(m14["location_id"] == "x") & (m14["split"] == "all")].iloc[0]
    row_both = mboth[(mboth["location_id"] == "x") & (mboth["split"] == "all") & (mboth["window_days"] == 14)].iloc[0]
    assert row_single["lead"] == 1 and row_single["false"] == 0
    assert row_both["lead"] == row_single["lead"] and row_both["false"] == row_single["false"]
    assert row_both["warned"] == row_single["warned"]


def test_portwatch_zero_baseline_is_not_disruption():
    from common.portwatch import label

    dates = pd.date_range("2024-01-01", periods=90, freq="D")
    frame = pd.DataFrame({"date": dates, "n_total": np.zeros(90, dtype=float)})
    rules = {**load_config(ROOT / "slice_red_sea" / "config.yaml")["disruption"]}
    out, episodes = label(frame, rules)
    assert episodes == [] and not out["disrupted"].any()


def test_fetch_gdacs_raises_on_http_error_body(monkeypatch):
    import requests
    from datetime import date
    from tools import fetch_gdacs

    class _BadResp:
        text = '{"error": "service unavailable"}'

        def raise_for_status(self):
            raise requests.HTTPError("503 Service Unavailable")

        def json(self):
            return {"error": "service unavailable"}

    class _FakeSess:
        def get(self, *args, **kwargs):
            return _BadResp()

    monkeypatch.setattr(fetch_gdacs.time, "sleep", lambda _s: None)
    with pytest.raises(requests.HTTPError):
        fetch_gdacs.fetch_year(_FakeSess(), "TC", 2024, date(2024, 12, 31))


def test_portwatch_missing_gap_not_merged_into_continuous_disruption():
    from common.portwatch import label

    dates = pd.date_range("2024-01-01", "2024-03-31", freq="D")
    vals = np.full(len(dates), 100.0)
    vals[(dates >= "2024-03-01") & (dates <= "2024-03-03")] = 10.0
    vals[(dates >= "2024-03-22") & (dates <= "2024-03-31")] = 10.0
    frame = pd.DataFrame({"date": dates, "n_total": vals})
    # Drop March 4..21 (18 missing days > merge_gap_days=7).
    frame = frame[(frame["date"] < "2024-03-04") | (frame["date"] > "2024-03-21")].reset_index(drop=True)
    rules = {**load_config(ROOT / "slice_red_sea" / "config.yaml")["disruption"], "smooth_days": 1, "min_days": 2}
    _, episodes = label(frame, rules)
    assert len(episodes) == 2 and episodes[0]["end"].isoformat() == "2024-03-03"
    assert episodes[1]["start"].isoformat() == "2024-03-22"


def test_compare_subtask_rejects_duplicates_and_nans(tmp_path, monkeypatch):
    from benchmark import compare_subtask

    spark_csv = tmp_path / "spark.csv"
    dask_csv = tmp_path / "dask.csv"
    spark_csv.write_text("location_id,day,n_events,weight_sum\nhormuz,2024-01-01,2,3.0\n")
    dask_csv.write_text("location_id,day,n_events,weight_sum\nhormuz,2024-01-01,2,3.0\nhormuz,2024-01-01,2,\n")
    monkeypatch.setattr(sys, "argv", ["compare_subtask.py", f"spark={spark_csv}", f"dask={dask_csv}"])
    with pytest.raises(SystemExit) as exc:
        compare_subtask.main()
    assert exc.value.code == 1


def test_excluded_periods_drop_alerts_disruptions_and_days():
    """A data outage (evaluation.exclude_periods) removes its alerts, the disruptions whose warning
    window overlaps it, its days from the false-alarm denominator, and its time from the random baseline."""
    cfg = {**CFG, "splits": {}, "windows_days": [30], "random_trials": 50,
           "exclude_periods": [{"start": "2024-06-01", "end": "2024-06-30"}]}
    alerts = pd.DataFrame({"location_id": "x", "loc_variant": "circle", "signal": "incident", "rule": "z3",
                           "time": pd.to_datetime(["2024-03-01", "2024-06-15", "2024-07-10", "2024-09-20"])})
    disruptions = pd.DataFrame({"location_id": "x",
                                "start": pd.to_datetime(["2024-07-15", "2024-10-01"]),   # first: window hits June
                                "end": pd.to_datetime(["2024-07-20", "2024-10-05"])})
    base = {**cfg, "exclude_periods": []}
    full, _, _ = ev.evaluate_all(alerts, disruptions, None, [LOC], [("circle", "incident")], ["z3"], PERIOD, base)
    cut, classified, warned = ev.evaluate_all(alerts, disruptions, None, [LOC], [("circle", "incident")], ["z3"],
                                              PERIOD, cfg)
    full, cut = full[full["location_id"] == "x"].iloc[0], cut[cut["location_id"] == "x"].iloc[0]
    assert (full["alerts"], full["disruptions"]) == (4, 2)
    assert (cut["alerts"], cut["disruptions"]) == (3, 1)                 # June alert and July disruption gone
    assert cut["region_days"] == pytest.approx(full["region_days"] - 30)
    assert "2024-06-15" not in classified["time"].astype(str).str[:10].tolist()
    assert warned["start"].astype(str).str[:10].tolist() == ["2024-10-01"]


def test_random_baseline_never_samples_excluded_time():
    pieces = ev.segments(*ns("2024-01-01", "2024-03-01"), [tuple(ns("2024-01-20", "2024-02-10"))])
    assert len(pieces) == 2 and pieces[0][1] == ns("2024-01-20")[0] and pieces[1][0] == ns("2024-02-10")[0]
    starts, ends = ns("2024-01-25"), ns("2024-01-27")       # inside the gap: random alerts cannot be "during"
    expected = ev.random_expectation(20, pieces, starts, ends, np.zeros(0, "int64"), np.zeros(0, "int64"), 1,
                                     {**CFG, "random_trials": 100}, np.random.default_rng(3))
    assert expected["during"] == 0


def test_split_boundaries_exclude_cross_boundary_disruptions_and_alerts():
    """Alerts within [hi - window, hi) of tune and disruptions within [lo, lo + window) of test
    are excluded from split-local precision/recall denominators while remaining scored in `all`."""
    period = {"start": "2024-01-01", "end": "2025-03-01"}
    cfg = {**CFG, "windows_days": [14], "random_trials": 20}
    alerts = pd.DataFrame({
        "location_id": "x", "loc_variant": "circle", "signal": "incident", "rule": "z3",
        "time": pd.to_datetime(["2024-12-28"]),
    })
    disruptions = pd.DataFrame({
        "location_id": "x",
        "start": pd.to_datetime(["2025-01-02"]),
        "end": pd.to_datetime(["2025-01-04"]),
    })
    m, _, _ = ev.evaluate_all(alerts, disruptions, None, [LOC], [("circle", "incident")], ["z3"], period, cfg)
    sub = m[m["location_id"] == "x"].set_index("split")
    assert (sub.loc["all", "lead"], sub.loc["all", "warned"], sub.loc["all", "false"]) == (1, 1, 0)
    assert (sub.loc["tune", "alerts"], sub.loc["tune", "false"]) == (0, 0)
    assert sub.loc["tune", "region_days"] == pytest.approx(sub.loc["all", "region_days"] - 60 - 14)
    assert (sub.loc["test", "disruptions"], sub.loc["test", "warned"]) == (0, 0)


def test_fetch_filter_exits_nonzero_on_failure_and_rebuilds_mentions(tmp_path, monkeypatch):
    from concurrent.futures import Future
    from slice_red_sea import fetch_filter

    cfg = {
        "period": {"start": "2024-01-01", "end": "2024-01-01"},
        "streams": ["english"],
        "filters": {"country_codes": ["YE"], "event_root_codes": ["14"],
                    "lat_min": 10.0, "lat_max": 20.0, "lon_min": 35.0, "lon_max": 50.0,
                    "include_translated": False},
    }
    out_dir = tmp_path / "data"
    stale_dir = out_dir / "candidates" / "mentions" / "stream=english"
    stale_dir.mkdir(parents=True)
    stale_file = stale_dir / "dt=2024-01-01.parquet"
    stale_file.write_bytes(b"stale")
    hash_file = out_dir / "candidates" / "mentions" / "_candidate_ids.sha256"
    hash_file.write_text("oldhash")
    cand_ev = out_dir / "candidates" / "events" / "stream=english"
    cand_ev.mkdir(parents=True)
    pd.DataFrame({"GLOBALEVENTID": ["100"]}).to_parquet(cand_ev / "dt=2024-01-01.parquet", index=False)

    class _SyncPool:
        def __init__(self, *_a, **_kw):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

        def submit(self, fn, *args):
            f = Future()
            f.set_result(fn(*args))
            return f

    monkeypatch.setattr(fetch_filter, "DATA", out_dir)
    monkeypatch.setattr(fetch_filter, "STREAMS", {"english": ""})
    monkeypatch.setattr(fetch_filter, "load_config", lambda: cfg)
    monkeypatch.setattr(fetch_filter, "check_candidate_box", lambda *_a: None)
    monkeypatch.setattr(fetch_filter, "ProcessPoolExecutor", _SyncPool)
    monkeypatch.setattr(fetch_filter, "run_day", lambda k, s, d: (d, 0, 0, ["network timeout"]))
    monkeypatch.setattr(sys, "argv", ["fetch_filter.py", "mentions"])
    with pytest.raises(SystemExit) as exc:
        fetch_filter.main()
    assert exc.value.code == 1
    assert not stale_file.exists()
    assert hash_file.read_text().strip() == "oldhash"

    # Succeeding on a partial date subset while stale files exist outside --start..--end must NOT overwrite the hash.
    outside_file = stale_dir / "dt=2024-01-02.parquet"
    outside_file.write_bytes(b"stale-day2")
    monkeypatch.setattr(fetch_filter, "run_day", lambda k, s, d: (d, 0, 0, []))
    monkeypatch.setattr(sys, "argv", ["fetch_filter.py", "mentions", "--start", "2024-01-01", "--end", "2024-01-01"])
    fetch_filter.main()
    assert hash_file.read_text().strip() == "oldhash"

    # Succeeding when the entire existing range is covered updates the candidate hash,
    # and respects config_streams (ignores unused translated stream + skips pool when jobs empty).
    outside_file.unlink()
    calls = []
    monkeypatch.setattr(fetch_filter, "run_day", lambda k, s, d: calls.append((k, s, d)) or (d, 0, 0, []))
    fetch_filter.main()
    assert hash_file.read_text().strip() != "oldhash"
    assert calls == [("mentions", "english", "2024-01-01")]


def test_outage_periods_from_counts_merge_runs_and_add_recovery():
    days = pd.date_range("2024-01-01", "2024-01-10").strftime("%Y-%m-%d")
    share = pd.Series(0.0, index=days)
    share[["2024-01-03", "2024-01-04", "2024-01-05"]] = 1.0
    share["2024-01-08"] = 0.6
    share["2024-01-09"] = 0.3          # below the 0.5 threshold
    periods = ev.outage_periods(share, {}, 28)
    assert [(p["start"], p["end"]) for p in periods] == [("2024-01-03", "2024-02-02"), ("2024-01-08", "2024-02-05")]
    assert ev.outage_periods(share, {"outage_min_missing_share": 0.95}, 28)[0]["start"] == "2024-01-03"
    assert len(ev.outage_periods(share, {"outage_min_missing_share": 0.95}, 28)) == 1


def test_fetch_gdacs_empty_results_writes_header_csv(tmp_path, monkeypatch):
    from tools import fetch_gdacs

    out_csv = tmp_path / "gdacs.csv"
    monkeypatch.setattr(fetch_gdacs, "fetch_year", lambda *_a: [])
    monkeypatch.setattr(sys, "argv", [
        "fetch_gdacs.py", "--start", "2024-01-01", "--end", "2024-01-05", "--out", str(out_csv),
    ])
    fetch_gdacs.main()
    loaded = pd.read_csv(out_csv)
    assert loaded.empty
    assert list(loaded.columns) == [
        "event_type", "event_id", "name", "alert_level", "start", "end", "lat", "lon", "countries"
    ]


def test_spotcheck_cameo_lookup_raises_on_http_error(tmp_path, monkeypatch):
    from requests import HTTPError
    from slice_red_sea import spotcheck

    class _ErrResp:
        text = "<html>error</html>"

        def raise_for_status(self):
            raise HTTPError("503 Server Error")

    monkeypatch.setattr(spotcheck, "ROOT", tmp_path)
    monkeypatch.setattr(spotcheck.requests, "get", lambda *_a, **_kw: _ErrResp())
    with pytest.raises(HTTPError, match="503"):
        spotcheck.cameo_lookup()
    assert not (tmp_path / "data" / "CAMEO.eventcodes.txt").exists()
