"""Smoke test for the Docker network: wait until the console reads every node
and the chain has moved past a few blocks.

    docker compose up --build -d && python3 docker/smoke.py
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.request

URL = f"http://127.0.0.1:{os.environ.get('CONSOLE_PORT', '8080')}/api/v1/state"


def main(
    nodes: int = int(os.environ.get("SMOKE_NODES", "4")), height: int = 5, timeout_s: float = 120
) -> int:
    deadline = time.monotonic() + timeout_s
    last = "no answer yet"
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(URL, timeout=3) as r:
                net = json.load(r)["network"]
            reach = f"{net['nodes_reachable']}/{net['nodes_total']}"
            last = f"{reach} nodes, height {net.get('height')}"
            if net["nodes_reachable"] == nodes and (net.get("height") or 0) > height:
                print(f"ok: {last}")
                return 0
        except OSError as e:
            last = str(e)
        time.sleep(2)
    print(f"timed out: {last}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
