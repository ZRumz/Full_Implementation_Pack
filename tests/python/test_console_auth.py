"""The SSO gate in front of the console: only the proxy's headers count."""

from __future__ import annotations

import threading
import urllib.error
import urllib.request
from collections.abc import Iterator

import pytest

from agentnet.console.auth import AuthConfigError, ProxyAuth
from agentnet.console.server import ConsoleServer
from agentnet.console.state import Collector, ConsoleConfig, NodeTarget


def _auth(trusted: str = "127.0.0.1/32", groups: str = "console-viewer") -> ProxyAuth:
    auth = ProxyAuth.from_settings(trusted, groups)
    assert auth is not None
    return auth


def test_no_proxy_means_no_gate() -> None:
    assert ProxyAuth.from_settings("", "console-viewer") is None
    assert ProxyAuth.from_settings("  ", "") is None


def test_proxy_without_groups_fails_closed() -> None:
    with pytest.raises(AuthConfigError, match="CONSOLE_ALLOWED_GROUPS"):
        ProxyAuth.from_settings("172.18.0.0/16", " , ")


def test_bad_proxy_address_is_rejected() -> None:
    with pytest.raises(AuthConfigError, match="not an IP or CIDR"):
        ProxyAuth.from_settings("proxy.internal", "console-viewer")


def test_only_the_trusted_peer_can_vouch() -> None:
    auth = _auth("172.18.0.5/32")
    good = {"X-Forwarded-User": "ana", "X-Forwarded-Groups": "console-viewer"}
    assert auth.check("172.18.0.5", good["X-Forwarded-User"], good["X-Forwarded-Groups"]) == (
        200,
        "ana",
    )
    # the same valid headers from anywhere else are worth nothing
    assert auth.check("172.18.0.9", "ana", "console-viewer")[0] == 403
    assert auth.check("not-an-ip", "ana", "console-viewer")[0] == 403


def test_missing_user_is_401_and_wrong_group_is_403() -> None:
    auth = _auth()
    assert auth.check("127.0.0.1", "", "console-viewer")[0] == 401
    assert auth.check("127.0.0.1", "ana", "finance")[0] == 403
    assert auth.check("127.0.0.1", "ana", "")[0] == 403
    assert auth.check("127.0.0.1", "ana", "finance, console-viewer")[0] == 200


@pytest.fixture()
def gated_server(request: pytest.FixtureRequest) -> Iterator[str]:
    auth = _auth(trusted=request.param)
    # one unreachable node: the gate is what is under test, not the reads
    collector = Collector([NodeTarget("node-0", "127.0.0.1", 1)], ConsoleConfig())
    server = ConsoleServer(("127.0.0.1", 0), collector, auth)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()


def _get(url: str, headers: dict[str, str] | None = None) -> int:
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


@pytest.mark.parametrize("gated_server", ["127.0.0.1/32"], indirect=True)
def test_http_gate_end_to_end(gated_server: str) -> None:
    ok = {"X-Forwarded-User": "ana", "X-Forwarded-Groups": "console-viewer"}
    assert _get(f"{gated_server}/api/v1/state") == 401
    assert _get(f"{gated_server}/api/v1/state", {"X-Forwarded-User": "ana"}) == 403
    assert _get(f"{gated_server}/api/v1/state", ok) == 200
    assert _get(f"{gated_server}/healthz") == 200  # health check stays open


@pytest.mark.parametrize("gated_server", ["10.9.9.9/32"], indirect=True)
def test_direct_access_with_forged_headers_is_refused(gated_server: str) -> None:
    ok = {"X-Forwarded-User": "ana", "X-Forwarded-Groups": "console-viewer"}
    assert _get(f"{gated_server}/api/v1/state", ok) == 403
    assert _get(f"{gated_server}/") == 403
