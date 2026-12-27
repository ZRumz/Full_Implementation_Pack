"""HTTP side of the operator console: a read API and the console page.

Only ``GET`` and ``HEAD`` exist. There is no route that writes to a node:
per ARCH-BASELINE-002 section 17.2, a change reaches the chain only as a
transaction carrying an ActionToken that approvers signed with their own
keys, and that path is not built yet.

The server has no login. Run it on a private network or bind it to
localhost (the Docker setup publishes it on 127.0.0.1 only) and put SSO in
front of it before anyone else can reach it.
"""

from __future__ import annotations

import json
import logging
import re
import threading
from collections.abc import Callable
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import resources
from typing import Any
from urllib.parse import parse_qs, urlsplit

from agentnet.action_token import ActionTokenBook, token_to_dict
from agentnet.console.state import Collector, block_detail, summarize_block
from agentnet.rbap import Permission, Principal

log = logging.getLogger(__name__)

MAX_PAGE = 50

SECURITY_HEADERS = {
    "Content-Security-Policy": (
        "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; "
        "form-action 'none'"
    ),
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store",
}


def _page() -> bytes:
    return resources.files("agentnet.console").joinpath("static/index.html").read_bytes()


PrincipalResolver = Callable[[BaseHTTPRequestHandler], Principal | None]


def _no_principal(_handler: BaseHTTPRequestHandler) -> Principal | None:
    """Default: nobody is signed in, because no sign-in exists yet (SSO is
    missing). Every role-checked route therefore answers 403."""
    return None


class ConsoleServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(
        self,
        addr: tuple[str, int],
        collector: Collector,
        *,
        tokens: ActionTokenBook | None = None,
        resolve_principal: PrincipalResolver = _no_principal,
    ) -> None:
        self.collector = collector
        self.page = _page()
        self.tokens = tokens
        self.resolve_principal = resolve_principal
        super().__init__(addr, _Handler)


class _Handler(BaseHTTPRequestHandler):
    server: ConsoleServer
    server_version = "agentnet-console"
    sys_version = ""
    # A client that connects and then sends nothing is dropped after this many
    # seconds; otherwise its thread would wait on the socket indefinitely.
    timeout = 10.0

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - stdlib name
        log.debug("%s %s", self.address_string(), format % args)

    # Every method other than GET and HEAD is refused: the console reads only.
    def _refuse(self) -> None:
        self._send(
            HTTPStatus.METHOD_NOT_ALLOWED,
            {"error": "read-only console: changes need a signed ActionToken"},
            extra={"Allow": "GET, HEAD"},
        )

    do_POST = do_PUT = do_PATCH = do_DELETE = _refuse

    def do_HEAD(self) -> None:
        self.do_GET(head=True)

    def do_GET(self, head: bool = False) -> None:
        url = urlsplit(self.path)
        q = parse_qs(url.query)
        path = url.path.rstrip("/") or "/"
        c = self.server.collector
        try:
            if path in ("/", "/index.html"):
                self._send(HTTPStatus.OK, self.server.page, "text/html; charset=utf-8", head=head)
            elif path == "/healthz":
                self._send(HTTPStatus.OK, {"ok": True}, head=head)
            elif path == "/api/v1/state":
                self._send(HTTPStatus.OK, c.snapshot(), head=head)
            elif path == "/api/v1/blocks":
                self._blocks(q, head)
            elif m := re.fullmatch(r"/api/v1/blocks/(\d+)", path):
                self._block(int(m.group(1)), head)
            elif path == "/api/v1/action-tokens":
                self._action_tokens(head)
            else:
                self._send(HTTPStatus.NOT_FOUND, {"error": "not found"}, head=head)
        except _NodeError as e:
            self._send(HTTPStatus.BAD_GATEWAY, {"error": str(e)}, head=head)
        except ValueError:
            self._send(HTTPStatus.BAD_REQUEST, {"error": "bad parameter"}, head=head)

    def _blocks(self, q: dict[str, list[str]], head: bool) -> None:
        """Newest first: ``?before=H`` lists blocks below height H."""
        reader = self.server.collector.reference_reader()
        if reader is None:
            raise _NodeError("no node can be read")
        limit = max(1, min(int(q.get("limit", ["20"])[0]), MAX_PAGE))
        with self.server.collector.lock:
            ref = self.server.collector.reference
            top = self.server.collector.nodes[ref].metrics if ref else None
        height = top.height if top else 0
        before = int(q.get("before", [str(height + 1)])[0])
        end = min(before - 1, height)
        start = max(0, end - limit + 1)
        blocks: list[dict[str, Any]] = []
        if end >= 0:
            try:
                blocks = reader.blocks(start, end - start + 1)
            except Exception as e:
                raise _NodeError(f"node read failed: {type(e).__name__}") from e
        rows = sorted((summarize_block(b) for b in blocks), key=lambda b: -b["height"])
        self._send(
            HTTPStatus.OK,
            {"height": height, "blocks": rows, "source": ref},
            head=head,
        )

    def _block(self, height: int, head: bool) -> None:
        reader = self.server.collector.reference_reader()
        if reader is None:
            raise _NodeError("no node can be read")
        try:
            blocks = reader.blocks(height, 1)
        except Exception as e:
            raise _NodeError(f"node read failed: {type(e).__name__}") from e
        if not blocks:
            self._send(HTTPStatus.NOT_FOUND, {"error": "no such block"}, head=head)
            return
        self._send(HTTPStatus.OK, block_detail(blocks[0]), head=head)

    def _action_tokens(self, head: bool) -> None:
        """Read-only list of ActionTokens and their audit log. Needs the READ
        permission (RBAP). With no principal resolved, it answers 403."""
        principal = self.server.resolve_principal(self)
        if principal is None:
            self._send(
                HTTPStatus.FORBIDDEN,
                {"error": "sign-in is not configured; no principal to check"},
                head=head,
            )
            return
        if not principal.can(Permission.READ):
            self._send(HTTPStatus.FORBIDDEN, {"error": "missing permission: read"}, head=head)
            return
        book = self.server.tokens
        tokens = book.tokens() if book else ()
        audit = book.audit_log() if book else ()
        self._send(
            HTTPStatus.OK,
            {
                "tokens": [token_to_dict(t) for t in tokens],
                "audit": [vars(e) for e in audit],
            },
            head=head,
        )

    def _send(
        self,
        status: HTTPStatus,
        body: Any,
        content_type: str = "application/json",
        head: bool = False,
        extra: dict[str, str] | None = None,
    ) -> None:
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        for k, v in (SECURITY_HEADERS | (extra or {})).items():
            self.send_header(k, v)
        self.end_headers()
        if not head:
            self.wfile.write(data)


class _NodeError(RuntimeError):
    pass


def poll_forever(collector: Collector, stop: threading.Event) -> None:
    interval = collector.config.poll_ms / 1000
    while not stop.is_set():
        try:
            collector.poll(wait_s=collector.config.read_wait_s)
        except Exception:
            log.exception("poll failed")
        stop.wait(interval)
