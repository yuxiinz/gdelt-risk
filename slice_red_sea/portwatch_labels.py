"""Thin case-study wrapper around common.portwatch (defaults to slice_red_sea/config.yaml and data/)."""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parent))
from common.portwatch import PORT_FIELDS, PORTS_URL, SERVICE, URL, fetch, label, run  # noqa: F401, E402

DATA = Path(os.environ.get("RISK_DATA", ROOT / "data"))
CONFIG_PATH = Path(os.environ.get("RISK_CONFIG", ROOT / "config.yaml"))


def main() -> None:
    run(CONFIG_PATH, DATA)


if __name__ == "__main__":
    main()
