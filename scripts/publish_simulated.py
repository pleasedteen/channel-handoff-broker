#!/usr/bin/env python3
"""Publish the bundled local simulated JSONL data to a running broker.

Examples:

    python3 scripts/publish_simulated.py
    python3 scripts/publish_simulated.py --url http://127.0.0.1:18080 --concurrency 8
    python3 scripts/publish_simulated.py --file /path/to/events.jsonl
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from broker.cli import main  # noqa: E402

if __name__ == "__main__":
    arguments = [
        "publish-file",
        "--file",
        str(ROOT / "data" / "simulated_events.jsonl"),
        *sys.argv[1:],
    ]
    raise SystemExit(main(arguments))
