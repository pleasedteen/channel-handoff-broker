#!/usr/bin/env python3
"""Run a duty-program worker against the local broker.

Examples:

    python3 scripts/duty_worker.py --name duty-build --channels build
    python3 scripts/duty_worker.py --name duty-deploy --channels deploy
    python3 scripts/duty_worker.py --name duty-all --channels build,deploy --poll-wait 1
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from broker.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main(["worker", *sys.argv[1:]]))
