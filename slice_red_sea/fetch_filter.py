"""Stream GDELT 2.0 15-minute files for the slice period and keep only what the slice needs.

Pass 1 (events): every event whose ActionGeo is inside the candidate box (or whose
place name matches a pattern) -> data/candidates/events/stream=*/dt=*.parquet.
Pass 2 (mentions): every mention of a pass-1 candidate event
-> data/candidates/mentions/stream=*/dt=*.parquet.
Both passes also write per-batch global row counts (for volume normalisation) and
a list of missing files. Nothing else is stored; raw zips stay in memory.

Each (pass, stream, day) is one unit of work whose output file is written last,
so the script can be stopped and re-run: finished days are skipped.

    uv run python slice_red_sea/fetch_filter.py events
    uv run python slice_red_sea/fetch_filter.py mentions
"""

from __future__ import annotations

import argparse
import hashlib
import math
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import date, datetime, timedelta
import os
from pathlib import Path

import pandas as pd
import requests
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.config import load_config as resolve_config  # noqa: E402
from common.gdelt import (EVENT_COLUMNS, EVENT_KEEP, MENTION_COLUMNS, MENTION_KEEP,  # noqa: E402
                          STREAMS, config_streams, fetch_table)

ROOT = Path(__file__).resolve().parent
# RISK_DATA / RISK_CONFIG let the same script fill another data set (e.g. the live run).
DATA = Path(os.environ.get("RISK_DATA", ROOT / "data"))
CONFIG_PATH = Path(os.environ.get("RISK_CONFIG", ROOT / "config.yaml"))
# Set in each worker by init_worker.
_CONFIG: dict = {}
_CANDIDATE_IDS: frozenset[int] = frozenset()
_SESSION: requests.Session | None = None


def load_config() -> dict:
    return resolve_config(CONFIG_PATH)


def _location_boxes(config: dict) -> list[tuple[tuple[float, float], tuple[float, float]]]:
    """(lat_range, lon_range) covering every location's circle and region box."""
    boxes = []
    for loc in config["locations"]:
        dlat = loc["radius_km"] / 111.2
        dlon = loc["radius_km"] / (111.2 * math.cos(math.radians(abs(loc["lat"]) + dlat)))
        boxes.append(((loc["lat"] - dlat, loc["lat"] + dlat), (loc["lon"] - dlon, loc["lon"] + dlon)))
        boxes.append((tuple(loc["region_bbox"]["lat"]), tuple(loc["region_bbox"]["lon"])))
    return boxes


def check_candidate_box(config: dict) -> None:
    """The candidate box is a download pre-filter, so it must contain everything a location
    can match: each circle (radius_km around lat / lon) and each region box. Otherwise the
    slice silently misses events that the full archive (e.g. on the cluster) contains.
    Gazetteer features and country centroids are not checked here; name_patterns cover them."""
    box = config["candidate_filter"]
    if box.get("mode") == "locations":
        return
    (lat0, lat1), (lon0, lon1) = box["lat"], box["lon"]
    problems = []
    for loc in config["locations"]:
        dlat = loc["radius_km"] / 111.2
        dlon = loc["radius_km"] / (111.2 * math.cos(math.radians(abs(loc["lat"]) + dlat)))
        need = {"circle": ((loc["lat"] - dlat, loc["lat"] + dlat), (loc["lon"] - dlon, loc["lon"] + dlon)),
                "region box": (tuple(loc["region_bbox"]["lat"]), tuple(loc["region_bbox"]["lon"]))}
        for what, ((a0, a1), (o0, o1)) in need.items():
            if a0 < lat0 or a1 > lat1 or o0 < lon0 or o1 > lon1:
                problems.append(f"{loc['id']} {what} spans lat {a0:.2f}..{a1:.2f}, lon {o0:.2f}..{o1:.2f}")
    if problems:
        raise ValueError(f"candidate_filter box lat {lat0}..{lat1}, lon {lon0}..{lon1} is too small: "
                         + "; ".join(problems))


def init_worker(config: dict, candidate_ids: frozenset[int]) -> None:
    global _CONFIG, _CANDIDATE_IDS, _SESSION
    _CONFIG = config
    _CANDIDATE_IDS = candidate_ids
    _SESSION = requests.Session()


def batch_stamps(day: date) -> list[str]:
    start = datetime(day.year, day.month, day.day)
    return [(start + timedelta(minutes=15 * i)).strftime("%Y%m%d%H%M%S") for i in range(96)]


def filter_events(frame: pd.DataFrame) -> pd.DataFrame:
    box = _CONFIG["candidate_filter"]
    lat = pd.to_numeric(frame["ActionGeo_Lat"], errors="coerce")
    lon = pd.to_numeric(frame["ActionGeo_Long"], errors="coerce")
    if box.get("mode") == "locations":
        in_box = pd.Series(False, index=frame.index)
        for (a0, a1), (o0, o1) in _location_boxes(_CONFIG):
            in_box = in_box | (lat.between(a0, a1) & lon.between(o0, o1))
    else:
        in_box = lat.between(*box["lat"]) & lon.between(*box["lon"])
    patterns = box.get("name_patterns") or []
    if patterns:
        pattern = "|".join(patterns)
        by_name = frame["ActionGeo_FullName"].str.contains(pattern, case=False, regex=True, na=False)
    else:
        by_name = pd.Series(False, index=frame.index)
    country_codes = {str(c) for loc in _CONFIG["locations"] for c in loc.get("country_fallback", [])}
    if country_codes:
        geo_type = pd.to_numeric(frame["ActionGeo_Type"], errors="coerce")
        by_country = (geo_type == 1) & frame["ActionGeo_CountryCode"].isin(country_codes)
    else:
        by_country = pd.Series(False, index=frame.index)
    feature_ids = {str(f) for loc in _CONFIG["locations"] for f in loc.get("feature_ids", [])}
    if feature_ids:
        by_feature = frame["ActionGeo_FeatureID"].isin(feature_ids)
    else:
        by_feature = pd.Series(False, index=frame.index)
    return frame.loc[in_box | by_name | by_country | by_feature, EVENT_KEEP]


def run_day(kind: str, stream: str, day_text: str) -> tuple[str, int, int, list[str]]:
    """Process one stream-day. Returns (day, kept rows, missing files, errors)."""
    prefix = STREAMS[stream]
    table = "export" if kind == "events" else "mentions"
    columns = EVENT_COLUMNS if kind == "events" else MENTION_COLUMNS
    out_dir = DATA / "candidates" / kind / f"stream={stream}"
    count_dir = DATA / "counts" / kind / f"stream={stream}"
    out_path = out_dir / f"dt={day_text}.parquet"
    kept: list[pd.DataFrame] = []
    counts: list[dict] = []
    errors: list[str] = []
    for stamp in batch_stamps(date.fromisoformat(day_text)):
        try:
            frame = fetch_table(_SESSION, stamp, prefix, table, columns)
        except Exception as error:  # noqa: BLE001 - record and continue; coverage report shows it
            errors.append(str(error))
            counts.append({"batch": stamp, "rows": -1})
            continue
        if frame is None:
            counts.append({"batch": stamp, "rows": 0, "missing": True})
            continue
        counts.append({"batch": stamp, "rows": len(frame), "missing": False})
        if kind == "events":
            part = filter_events(frame)
        else:
            ids = pd.to_numeric(frame["GLOBALEVENTID"], errors="coerce")
            part = frame.loc[ids.isin(_CANDIDATE_IDS), MENTION_KEEP]
        if len(part):
            part = part.assign(batch=stamp)
            kept.append(part)
    out_dir.mkdir(parents=True, exist_ok=True)
    count_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(counts).to_parquet(count_dir / f"dt={day_text}.parquet", index=False)
    result = pd.concat(kept, ignore_index=True) if kept else pd.DataFrame(columns=[*(
        EVENT_KEEP if kind == "events" else MENTION_KEEP), "batch"])
    if errors:
        # Leave no output file so a re-run retries this day.
        return day_text, len(result), sum(1 for c in counts if c.get("missing")), errors
    tmp = out_path.with_suffix(".tmp")
    result.to_parquet(tmp, index=False)
    tmp.replace(out_path)
    return day_text, len(result), sum(1 for c in counts if c.get("missing")), errors


def load_candidate_ids(streams: list[str] | None = None) -> frozenset[int]:
    paths = sorted((DATA / "candidates" / "events").glob("stream=*/dt=*.parquet"))
    if streams is not None:
        wanted = {f"stream={s}" for s in streams}
        paths = [p for p in paths if p.parent.name in wanted]
    if not paths:
        sys.exit("Run the events pass first.")
    ids = pd.concat(pd.read_parquet(p, columns=["GLOBALEVENTID"]) for p in paths)["GLOBALEVENTID"]
    return frozenset(pd.to_numeric(ids, errors="coerce").dropna().astype("int64").tolist())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("kind", choices=["events", "mentions"])
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--start")
    parser.add_argument("--end")
    args = parser.parse_args()

    config = load_config()
    check_candidate_box(config)
    streams = config_streams(config)
    start = date.fromisoformat(args.start or config["period"]["start"])
    end = date.fromisoformat(args.end or config["period"]["end"])
    candidate_ids = load_candidate_ids(streams) if args.kind == "mentions" else frozenset()
    mn_hash_file = DATA / "candidates" / "mentions" / "_candidate_ids.sha256"
    cand_hash = ""
    if args.kind == "mentions":
        print(f"{len(candidate_ids):,} candidate event ids", flush=True)
        cand_hash = hashlib.sha256((",".join(streams) + "|" + ",".join(map(str, sorted(candidate_ids)))).encode()).hexdigest()
        saved_hash = mn_hash_file.read_text().strip() if mn_hash_file.exists() else ""
        if saved_hash != cand_hash:
            # Candidate event set changed since the previous mentions pass; rebuild mentions in range.
            cur = start
            while cur <= end:
                for stream in streams:
                    stale = DATA / "candidates" / "mentions" / f"stream={stream}" / f"dt={cur.isoformat()}.parquet"
                    if stale.exists():
                        stale.unlink()
                cur += timedelta(days=1)

    jobs = []
    day = start
    while day <= end:
        for stream in streams:
            out = DATA / "candidates" / args.kind / f"stream={stream}" / f"dt={day.isoformat()}.parquet"
            if not out.exists():
                jobs.append((args.kind, stream, day.isoformat()))
        day += timedelta(days=1)
    print(f"{len(jobs)} stream-days to process", flush=True)

    failed = 0
    began = time.time()
    if jobs:
        with ProcessPoolExecutor(args.workers, initializer=init_worker, initargs=(config, candidate_ids)) as pool:
            futures = {pool.submit(run_day, *job): job for job in jobs}
            for done, future in enumerate(as_completed(futures), start=1):
                kind, stream, day_text = futures[future]
                _, rows, missing, errors = future.result()
                if errors:
                    failed += 1
                    print(f"[{done}/{len(jobs)}] {stream} {day_text}: {len(errors)} errors, will retry on re-run: {errors[0]}", flush=True)
                elif done % 20 == 0 or missing:
                    rate = done / (time.time() - began)
                    print(f"[{done}/{len(jobs)}] {stream} {day_text}: kept {rows:,}, missing {missing} "
                          f"({rate * 60:.1f} stream-days/min)", flush=True)
    print(f"finished; {failed} stream-days failed" if failed else "finished; all stream-days done", flush=True)
    if failed:
        sys.exit(1)
    if args.kind == "mentions":
        wanted_dirs = {f"stream={s}" for s in streams}
        outside = any(
            p.parent.name in wanted_dirs
            and not (start.isoformat() <= p.stem.removeprefix("dt=") <= end.isoformat())
            for p in (DATA / "candidates" / "mentions").glob("stream=*/dt=*.parquet")
        )
        if not outside:
            mn_hash_file.parent.mkdir(parents=True, exist_ok=True)
            mn_hash_file.write_text(cand_hash)


if __name__ == "__main__":
    main()
