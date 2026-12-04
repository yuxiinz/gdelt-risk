"""Small-multiple figure per location: PortWatch traffic on top, daily max z per location variant below.

Writes data/results/<location_id>.png.
"""

from __future__ import annotations

import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
import yaml  # noqa: E402,F401

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.config import load_config  # noqa: E402

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "data" / "results"
FIGS = ROOT / "figures"

# Reference palette (dataviz skill, light mode), categorical slots in fixed order.
SURFACE, INK, INK2, GRID = "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df"
SERIES = {"incident": "#2a78d6", "event": "#eb6834", "count": "#1baf7a"}
SIGNAL_LABEL = {"incident": "incident-weighted (design)", "event": "event-weighted", "count": "naive URL count"}
VARIANT_LABEL = {"circle": "circle (radius around point)",
                 "gazetteer": "circle + named sea features (Red Sea, Gulf of Aden)", "region": "region box, city-level geocodes",
                 "region+country": "region box + country-level Yemen/Djibouti"}
Z_CLIP = 30

# Reference dates for reading the chart (public timeline of the Red Sea crisis).
MILESTONES = [
    ("2023-10-07", "Oct 7"),
    ("2023-10-19", "first Houthi launches"),
    ("2023-11-19", "Galaxy Leader seized"),
    ("2023-12-15", "carriers pause transits"),
    ("2024-01-12", "US/UK strikes"),
]


def style(ax) -> None:
    ax.set_facecolor(SURFACE)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=INK2, labelsize=8)
    ax.grid(axis="y", color=GRID, linewidth=0.6)


def main() -> None:
    config = load_config(ROOT / "config.yaml")
    scores = pd.read_parquet(OUT / "scores.parquet")
    traffic = pd.read_parquet(ROOT / "data" / "portwatch_daily.parquet")
    disruptions = pd.read_csv(ROOT / "data" / "disruptions.csv", parse_dates=["start", "end"])
    match = config["disruption"]
    start, end = pd.Timestamp(config["period"]["start"]), pd.Timestamp(config["period"]["end"])

    for loc in config["locations"]:
        lid = loc["id"]
        variants = [v for v in VARIANT_LABEL if not (lid != "bab_el_mandeb" and v in ("region+country", "gazetteer"))]
        n = 2 + len(variants)
        fig, axes = plt.subplots(n, 1, figsize=(11, 2.3 * n), sharex=True,
                                 gridspec_kw={"height_ratios": [1.2] + [1] * len(variants) + [0.8]})
        alerts = pd.read_csv(OUT / "alerts.csv", parse_dates=["time"])
        primary = config["primary"]
        fig.patch.set_facecolor(SURFACE)
        mine = disruptions[disruptions["location_id"] == lid]

        ax = axes[0]
        style(ax)
        t = traffic[(traffic["location_id"] == lid) & traffic["date"].between(start, end)]
        ax.plot(t["date"], t["n_total"], color="#b8b7b1", linewidth=0.8)
        ax.plot(t["date"], t["smooth"], color=INK, linewidth=1.6, label="3-day mean transits")
        ax.plot(t["date"], t["baseline"], color=INK2, linewidth=1.0, linestyle="--", label="baseline (8 same weekdays)")
        ax.set_ylabel("ships / day", color=INK2, fontsize=8)
        ax.set_title(f"{loc['name']} — PortWatch daily transits vs GDELT risk z (daily max)",
                     loc="left", color=INK, fontsize=11)
        ax.legend(loc="lower left", fontsize=7, frameon=False, labelcolor=INK2)
        top = ax.get_ylim()[1]
        for date, text in MILESTONES:
            ax.axvline(pd.Timestamp(date), color=INK2, linewidth=0.5, linestyle=":")
            ax.text(pd.Timestamp(date), top, f" {text}", rotation=90, va="top", ha="left", fontsize=6.5, color=INK2)

        for ax, variant in zip(axes[1:-1], variants):
            style(ax)
            for signal, color in SERIES.items():
                s = scores[(scores["location_id"] == lid) & (scores["loc_variant"] == variant) & (scores["signal"] == signal)]
                daily = s.set_index("time")["z"].resample("D").max().clip(upper=Z_CLIP)
                ax.plot(daily.index, daily.to_numpy(), color=color, linewidth=1.4 if signal == "incident" else 1.0,
                        label=SIGNAL_LABEL[signal])
            ax.axhline(config["rules"]["alert_z"], color="#d03b3b", linewidth=0.8, linestyle="--")
            ax.set_ylim(-3, Z_CLIP + 2)
            ax.set_ylabel("z", color=INK2, fontsize=8)
            mark = "  [primary]" if variant == primary["loc_variant"] else ""
            ax.text(0.005, 0.95, VARIANT_LABEL[variant] + mark, transform=ax.transAxes, va="top", fontsize=8, color=INK)
            fired = alerts[(alerts["location_id"] == lid) & (alerts["loc_variant"] == variant)
                           & (alerts["signal"] == "incident")]
            ax.plot(fired["time"], [-2] * len(fired), linestyle="none", marker="|", markersize=9,
                    color=SERIES["incident"], label="_alerts")

        ax = axes[-1]
        style(ax)
        s = scores[(scores["location_id"] == lid) & (scores["loc_variant"] == primary["loc_variant"])
                   & (scores["signal"] == primary["signal"])]
        level = s.set_index("time")["level_pct"].resample("D").max()
        ax.plot(level.index, level.to_numpy(), color=INK, linewidth=1.2)
        ax.set_ylim(0, 105)
        ax.set_ylabel("percentile", color=INK2, fontsize=8)
        ax.text(0.005, 0.95, f"long-run risk level: today vs all earlier history ({primary['loc_variant']}, "
                f"{primary['signal']})", transform=ax.transAxes, va="top", fontsize=8, color=INK)
        axes[1].legend(loc="upper right", fontsize=7, frameon=False, labelcolor=INK2, ncol=3)

        for ax in axes:
            ax.axvspan(start, start + pd.Timedelta(days=config["rules"]["baseline_days"]), color=GRID, alpha=0.5, lw=0)
            for _, row in mine.iterrows():
                ax.axvspan(row["start"], row["end"], color="#ec835a", alpha=0.15, lw=0)
                ax.axvspan(row["start"] - pd.Timedelta(days=max(match["match_windows_days"])),
                           row["start"] + pd.Timedelta(days=match["match_after_days"]),
                           facecolor="none", edgecolor="#ec835a", hatch="///", alpha=0.35, lw=0)
                ax.axvline(row["start"] - pd.Timedelta(days=min(match["match_windows_days"])),
                           color="#ec835a", linewidth=0.8, linestyle=":")
        axes[-1].xaxis.set_major_locator(mdates.MonthLocator())
        axes[-1].xaxis.set_major_formatter(mdates.DateFormatter("%b %Y"))
        fig.text(0.01, 0.003, f"Gray band: baseline warm-up. Orange fill: PortWatch disruption; hatched: "
                 f"{max(match['match_windows_days'])}-day match window, dotted: {min(match['match_windows_days'])}-day. "
                 f"Red dashed: z = {config['rules']['alert_z']}. Blue ticks: alerts (incident signal). "
                 f"z clipped at {Z_CLIP}.", fontsize=7, color=INK2)
        fig.tight_layout(rect=(0, 0.02, 1, 1))
        FIGS.mkdir(exist_ok=True)
        fig.savefig(FIGS / f"{lid}.png", dpi=150, facecolor=SURFACE)
        plt.close(fig)
        print(f"wrote figures/{lid}.png")


if __name__ == "__main__":
    main()
