"""Run the operator console.

    python -m agentnet.console --nodes "node-0=127.0.0.1:7000,node-1=127.0.0.1:7001"
    python -m agentnet.console --nodes 127.0.0.1:7000-7003
    python -m agentnet.console --check

The node list comes from ``--nodes`` (or ``--node``, repeated), else from
``CONSOLE_NODES``. ``--check`` reads every node once, prints one line per
node and exits: 0 if every node answered, 1 otherwise.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import threading

from agentnet.console.auth import AuthConfigError, ProxyAuth
from agentnet.console.server import ConsoleServer, poll_forever
from agentnet.console.state import (
    Approvals,
    Collector,
    ConsoleConfig,
    connection_report,
    parse_nodes,
)

log = logging.getLogger("agentnet.console")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="agentnet.console", description=__doc__.splitlines()[0])
    p.add_argument(
        "--nodes",
        default=None,
        metavar="LIST",
        help="nodes to read: NAME=HOST:PORT or HOST:PORT or HOST:FIRST-LAST, comma-separated "
        "(default: CONSOLE_NODES)",
    )
    p.add_argument(
        "--node", action="append", default=[], metavar="NAME=HOST:PORT", help=argparse.SUPPRESS
    )
    p.add_argument("--listen", default=os.environ.get("CONSOLE_LISTEN", "127.0.0.1:8080"))
    p.add_argument("--poll-ms", type=int, default=int(os.environ.get("CONSOLE_POLL_MS", "2000")))
    p.add_argument(
        "--approvals",
        default=os.environ.get("CONSOLE_APPROVALS", "2-of-3"),
        help="approver signatures an ActionToken would need; shown only, still an open decision",
    )
    p.add_argument(
        "--trusted-proxies",
        default=os.environ.get("CONSOLE_TRUSTED_PROXIES", ""),
        metavar="CIDR,...",
        help="addresses of the SSO proxy; when set, only it may reach the console (SSO on)",
    )
    p.add_argument(
        "--allowed-groups",
        default=os.environ.get("CONSOLE_ALLOWED_GROUPS", ""),
        metavar="GROUP,...",
        help="SSO groups that may read the console; required with --trusted-proxies",
    )
    p.add_argument(
        "--check", action="store_true", help="read every node once, print the result and exit"
    )
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    spec = ",".join(args.node) or args.nodes or os.environ.get("CONSOLE_NODES", "")
    if not spec.strip():
        p.error("no nodes: give --nodes, or set CONSOLE_NODES")
    try:
        targets = parse_nodes(spec)
        approvals = Approvals.parse(args.approvals)
        auth = ProxyAuth.from_settings(args.trusted_proxies, args.allowed_groups)
    except (ValueError, AuthConfigError) as e:
        p.error(str(e))
    config = ConsoleConfig(poll_ms=args.poll_ms, approvals=approvals)
    collector = Collector(targets, config)

    collector.poll()
    ok, report = connection_report(collector)
    if args.check:
        print(report)
        return 0 if ok else 1
    for line in report.splitlines():
        (log.info if ok else log.warning)("%s", line)

    host, _, port = args.listen.rpartition(":")
    stop = threading.Event()
    poller = threading.Thread(target=poll_forever, args=(collector, stop), daemon=True)
    poller.start()
    server = ConsoleServer((host, int(port)), collector, auth)
    log.info("console on http://%s:%s (read-only, %s)", host, port,
             "SSO proxy required" if auth else "no login: keep on a private network")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
