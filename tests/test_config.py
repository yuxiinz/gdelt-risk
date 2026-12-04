"""Config sanity: the slice's download pre-filter must contain every location it scores."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "slice_red_sea"))
sys.path.insert(0, str(ROOT))
from common.config import load_config  # noqa: E402
from fetch_filter import check_candidate_box  # noqa: E402

CONFIGS = [ROOT / "slice_red_sea" / "config.yaml", ROOT / "live" / "config_live.yaml"]


@pytest.mark.parametrize("path", CONFIGS, ids=lambda p: p.parent.name)
def test_candidate_box_contains_locations(path):
    check_candidate_box(load_config(path))


def test_box_that_misses_the_suez_circle_is_rejected():
    config = load_config(CONFIGS[0])
    config["candidate_filter"]["lon"] = [32.0, 52.0]   # the original box
    with pytest.raises(ValueError, match="suez circle"):
        check_candidate_box(config)


def test_locations_mode_filter_keeps_configured_sites_and_drops_outside(monkeypatch):
    import pandas as pd
    import fetch_filter

    cfg = load_config(CONFIGS[1])
    monkeypatch.setattr(fetch_filter, "_CONFIG", cfg)
    frame = pd.DataFrame({
        col: ["0"] * 3 for col in fetch_filter.EVENT_KEEP
    })
    frame["ActionGeo_Lat"] = ["12.6", "48.8", "0.0"]         # Bab el-Mandeb, Paris, Ocean
    frame["ActionGeo_Long"] = ["43.35", "2.35", "0.0"]
    frame["ActionGeo_FullName"] = ["Bab el-Mandeb", "Paris, France", "Nowhere"]
    kept = fetch_filter.filter_events(frame)
    assert kept["ActionGeo_FullName"].tolist() == ["Bab el-Mandeb"]

    monkeypatch.setattr(fetch_filter, "_CONFIG", {**cfg, "candidate_filter": {"mode": "locations", "name_patterns": []}})
    assert fetch_filter.filter_events(frame)["ActionGeo_FullName"].tolist() == ["Bab el-Mandeb"]


def test_locations_mode_filter_keeps_country_fallback_and_feature_id(monkeypatch):
    import pandas as pd
    import fetch_filter

    cfg = {**load_config(CONFIGS[1]), "candidate_filter": {"mode": "locations", "name_patterns": []}}
    monkeypatch.setattr(fetch_filter, "_CONFIG", cfg)
    frame = pd.DataFrame({col: ["0"] * 3 for col in fetch_filter.EVENT_KEEP})
    # Row 0: Iran country-centroid geocode (outside Hormuz circle/box, matches country_fallback IR with geo_type=1)
    # Row 1: Red Sea gazetteer FeatureID outside circle/box
    # Row 2: Unrelated Paris point
    frame["ActionGeo_Type"] = ["1", "2", "4"]
    frame["ActionGeo_CountryCode"] = ["IR", "XX", "FR"]
    frame["ActionGeo_FeatureID"] = ["0", "-1898541", "0"]
    frame["ActionGeo_Lat"] = ["32.0", "18.0", "48.8"]
    frame["ActionGeo_Long"] = ["53.0", "40.0", "2.35"]
    frame["ActionGeo_FullName"] = ["Iran", "Red Sea (general)", "Paris"]
    kept = fetch_filter.filter_events(frame)
    assert kept["ActionGeo_FullName"].tolist() == ["Iran", "Red Sea (general)"]
