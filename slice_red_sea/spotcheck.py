"""Draw a reproducible sample of 50 relevant events for manual review.

Samples Bab el-Mandeb events from the "region" variant, weighted toward events
that actually carry signal (more mentions), and writes spotcheck_sample.csv
with empty review columns: geo_ok, category_ok, about_shipping, note.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "data" / "results"
CAMEO_URL = "https://www.gdeltproject.org/data/lookups/CAMEO.eventcodes.txt"


def cameo_lookup() -> dict[str, str]:
    path = ROOT / "data" / "CAMEO.eventcodes.txt"
    if not path.exists():
        resp = requests.get(CAMEO_URL, timeout=60)
        resp.raise_for_status()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(resp.text, encoding="utf-8")
    table = pd.read_csv(path, sep="\t", dtype=str)
    return dict(zip(table.iloc[:, 0], table.iloc[:, 1]))


def main(location_id: str = "bab_el_mandeb", variant: str = "region", n: int = 50) -> None:
    tied = pd.read_parquet(OUT / "relevant_events.parquet")
    pool = tied[(tied["location_id"] == location_id) & (tied["loc_variant"] == variant)].copy()
    pool = pool[pool["added"] >= pd.Timestamp("2023-08-29")]
    weights = pd.to_numeric(pool["NumMentions"], errors="coerce").fillna(1).clip(upper=50)
    sample = pool.sample(n=min(n, len(pool)), weights=weights, random_state=7).sort_values("added")
    names = cameo_lookup()
    sample["cameo"] = sample["EventCode"].map(names)
    columns = ["event_id", "added", "stream", "EventCode", "cameo", "Actor1Name", "Actor2Name",
               "ActionGeo_FullName", "lat", "lon", "NumMentions", "SOURCEURL"]
    review = sample[columns].assign(geo_ok="", category_ok="", about_shipping="", note="")
    review.to_csv(ROOT / "spotcheck_sample.csv", index=False)
    print(f"{len(pool):,} events in pool; wrote {len(review)} rows to spotcheck_sample.csv")
    print(pool["ActionGeo_FullName"].value_counts().head(20).to_string())


if __name__ == "__main__":
    main()
