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
from pathlib import Path

from agentnet.action_token import ActionTokenBook
from agentnet.console.server import (
    ConsoleServer,
    PrincipalResolver,
    _no_principal,
    poll_forever,
)
from agentnet.console.sso import ProxyIdentity, RolesFile, load_roles
from agentnet.console.state import (
    Approvals,
    Collector,
    ConsoleConfig,
    connection_report,
    parse_nodes,
)

log = logging.getLogger("agentnet.console")


def _build_resolver(p: argparse.ArgumentParser, args: argparse.Namespace) -> PrincipalResolver:
    """Trusted proxies and a roles file come as a pair. Giving only one of them
    is an error: it would look configured while granting nobody access."""
    proxies = frozenset(x.strip() for x in args.trusted_proxies.split(",") if x.strip())
    if not proxies and not args.roles_file:
        return _no_principal
    if not proxies or not args.roles_file:
        p.error("--trusted-proxies and --roles-file must be given together")
    try:
        path = Path(args.roles_file)
        load_roles(path)  # fail at startup on a bad file; later changes are re-read
        return ProxyIdentity(proxies, RolesFile(path), args.user_header)
    except (OSError, ValueError) as e:
        p.error(f"roles file: {e}")
    raise AssertionError("unreachable")  # p.error exits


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
        "--action-tokens",
        default=os.environ.get("CONSOLE_ACTION_TOKENS", ""),
        metavar="FILE",
        help="JSON file where the ActionToken book is kept (default: off). A corrupt file "
        "stops the console at startup rather than starting with an empty book",
    )
    p.add_argument(
        "--trusted-proxies",
        default=os.environ.get("CONSOLE_TRUSTED_PROXIES", ""),
        metavar="IP[,IP...]",
        help="addresses of the SSO reverse proxy; only their requests may carry the user "
        "header (default: none, so every role-checked route answers 403)",
    )
    p.add_argument(
        "--roles-file",
        default=os.environ.get("CONSOLE_ROLES_FILE", ""),
        metavar="FILE",
        help='JSON object {"user": ["viewer" | "requester" | "approver"]}',
    )
    p.add_argument(
        "--user-header",
        default=os.environ.get("CONSOLE_USER_HEADER", "X-Auth-User"),
        help="header the proxy sets to the signed-in user (default: X-Auth-User)",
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

    given = [*args.node, *([args.nodes] if args.nodes else [])]
    spec = ",".join(given) or os.environ.get("CONSOLE_NODES", "")
    if not spec.strip():
        p.error("no nodes: give --nodes, or set CONSOLE_NODES")
    try:
        targets = parse_nodes(spec)
        approvals = Approvals.parse(args.approvals)
    except ValueError as e:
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
    book = ActionTokenBook(path=Path(args.action_tokens)) if args.action_tokens else None
    resolver = _build_resolver(p, args)
    server = ConsoleServer((host, int(port)), collector, tokens=book, resolve_principal=resolver)
    log.info("console on http://%s:%s (read-only)", host, port)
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
