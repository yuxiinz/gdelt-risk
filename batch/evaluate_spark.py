"""Backtest evaluation of a score_spark.py output: every alert rule variant against every disruption.

For each rule variant in config `evaluation.rule_variants` (the live rule and candidates such as
"z >= 3 and long-run level >= 90"), alerts are regenerated from the stored 15-minute scores with
the shared step function (Spark, per series). The small alert table then goes to the driver, where
common/evaluation.py matches it with PortWatch disruptions and GDACS hazards, computes recall,
three precisions, lead times, the random-alert baseline, and splits the period (tune / test).

    .venv/bin/python batch/evaluate_spark.py --config C --batch-out <score_spark --out> \\
        --disruptions disruptions.csv [--gdacs gdacs.csv] [--counts <ingest counts/gdelt_events>] --out <local dir>

Outputs in --out (small, local): metrics.csv (one row per location, plus "ALL" pooled, x variant x
signal x rule x split x window), alerts.csv (each alert and its class), disruptions.csv (each
disruption, warned or not, lead times). The pooled rows for the primary series, the article-count
baseline and the random baseline are printed.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from batch.score_spark import ALERT_SCHEMA, alert_series, build_session  # noqa: E402
from common.config import load_config  # noqa: E402
from common.evaluation import evaluate_all, outage_periods  # noqa: E402
from common.gdelt import config_streams  # noqa: E402

KEYS = ["location_id", "loc_variant", "signal"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", required=True)
    parser.add_argument("--batch-out", required=True, help="--out of batch/score_spark.py")
    parser.add_argument("--disruptions", required=True, help="PortWatch disruption episodes (portwatch_labels.py)")
    parser.add_argument("--gdacs", help="GDACS events (tools/fetch_gdacs.py); without it no alert is 'hazard'")
    parser.add_argument("--counts", help="ingest counts table: days mostly missing upstream (GDELT outages) and "
                        "the baseline recovery after them are added to evaluation.exclude_periods")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()

    config = load_config(args.config)
    rules, cfg = config["rules"], config["evaluation"]
    spark = build_session("gdelt-risk-evaluate", None)
    scores = spark.read.parquet(f"{args.batch_out.rstrip('/')}/score_15min/rules_version={rules['version']}")
    series = sorted(map(tuple, scores.select("loc_variant", "signal").distinct().toPandas().to_numpy()))
    if args.counts:
        share = (spark.read.parquet(args.counts).where(F.col("stream").isin(config_streams(config)))
                 .groupBy(F.col("dt").cast("string").alias("dt"))
                 .agg(F.avg(F.col("missing").cast("double")).alias("share")).toPandas().set_index("dt")["share"])
        derived = outage_periods(share, cfg, rules["baseline_days"])
        cfg = {**cfg, "exclude_periods": [*cfg.get("exclude_periods", []), *derived]}
        for p in derived:
            print(f"excluded: {p['start']} .. {p['end']} ({p['reason']})")

    frames = []
    for name, overrides in cfg["rule_variants"].items():
        alerts = (scores.groupBy(*KEYS).applyInPandas(alert_series({**rules, **overrides}), ALERT_SCHEMA)
                  .withColumn("rule", F.lit(name)))
        frames.append(alerts.toPandas())
    spark.stop()
    alerts = pd.concat(frames, ignore_index=True)
    alerts["time"] = pd.to_datetime(alerts["time"]).dt.tz_localize(None)

    disruptions = pd.read_csv(args.disruptions, parse_dates=["start", "end"])
    hazards = pd.read_csv(args.gdacs) if args.gdacs else None
    metrics, classified, warned = evaluate_all(alerts, disruptions, hazards, config["locations"], series,
                                               list(cfg["rule_variants"]), config["period"], cfg)
    args.out.mkdir(parents=True, exist_ok=True)
    metrics.to_csv(args.out / "metrics.csv", index=False)
    classified.to_csv(args.out / "alerts.csv", index=False)
    warned.to_csv(args.out / "disruptions.csv", index=False)

    primary = config.get("primary", {"loc_variant": "gazetteer", "signal": "incident"})
    shown = metrics[(metrics["location_id"] == "ALL") & (metrics["window_days"] == max(cfg["windows_days"]))
                    & (metrics["loc_variant"] == primary["loc_variant"])]
    columns = ["signal", "rule", "split", "alerts", "disruptions", "recall", "random_recall", "precision_warning",
               "random_precision_warning", "precision_event", "random_precision_event", "false_per_30d",
               "lead_earliest_median_days"]
    with pd.option_context("display.width", 250, "display.max_columns", 20):
        print(f"All locations pooled, {primary['loc_variant']}, {max(cfg['windows_days'])}-day window "
              f"(signal 'count' is the article-count baseline; random_* is the random-alert baseline):")
        print(shown[columns].sort_values(["signal", "rule", "split"]).to_string(index=False))
    print(f"wrote {args.out}/metrics.csv ({len(metrics)} rows), alerts.csv, disruptions.csv")


if __name__ == "__main__":
    main()
