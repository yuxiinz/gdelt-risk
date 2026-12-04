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
