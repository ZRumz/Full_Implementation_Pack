"""Run the operator console.

    python -m agentnet.console \\
        --node node-0=127.0.0.1:7000 --node node-1=127.0.0.1:7001 \\
        --listen 127.0.0.1:8080

Nodes can also come from ``CONSOLE_NODES`` (comma-separated ``NAME=HOST:PORT``).
"""

from __future__ import annotations

import argparse
import logging
import os
import threading

from agentnet.console.server import ConsoleServer, poll_forever
from agentnet.console.state import Approvals, Collector, ConsoleConfig, NodeTarget

log = logging.getLogger("agentnet.console")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="agentnet.console", description=__doc__.splitlines()[0])
    p.add_argument(
        "--node",
        action="append",
        default=[],
        metavar="NAME=HOST:PORT",
        help="node to read; repeat for several (or set CONSOLE_NODES)",
    )
    p.add_argument("--listen", default=os.environ.get("CONSOLE_LISTEN", "127.0.0.1:8080"))
    p.add_argument("--poll-ms", type=int, default=int(os.environ.get("CONSOLE_POLL_MS", "2000")))
    p.add_argument(
        "--approvals",
        default=os.environ.get("CONSOLE_APPROVALS", "2-of-3"),
        help="approver signatures an ActionToken would need; shown only, still an open decision",
    )
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    specs = args.node or [s for s in os.environ.get("CONSOLE_NODES", "").split(",") if s.strip()]
    if not specs:
        p.error("give at least one --node, or set CONSOLE_NODES")
    targets = [NodeTarget.parse(s.strip()) for s in specs]
    host, _, port = args.listen.rpartition(":")
    config = ConsoleConfig(poll_ms=args.poll_ms, approvals=Approvals.parse(args.approvals))
    collector = Collector(targets, config)

    stop = threading.Event()
    poller = threading.Thread(target=poll_forever, args=(collector, stop), daemon=True)
    poller.start()
    server = ConsoleServer((host, int(port)), collector)
    log.info(
        "console on http://%s:%s reading %s (read-only)",
        host,
        port,
        ", ".join(f"{t.name}={t.endpoint}" for t in targets),
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        server.server_close()


if __name__ == "__main__":
    main()
