"""The read-only ActionToken route: RBAP gates it, and nothing can write through it."""

from __future__ import annotations

import json
import pathlib
import threading
import urllib.error
import urllib.request
from collections.abc import Iterator

import pytest
from test_console import _cluster

from agentnet.action_token import ActionTokenBook, Intent
from agentnet.console.server import ConsoleServer
from agentnet.rbap import Principal, Role

REQ = Principal("alice", frozenset({Role.REQUESTER}))
VIEWER = Principal("vic", frozenset({Role.VIEWER}))
NOBODY = Principal("nobody", frozenset())


def _book() -> ActionTokenBook:
    book = ActionTokenBook()
    intent = Intent(
        agent_id="agent-1",
        subject_tx_hash="ab" * 32,
        chain_id="devnet-1",
        allowed_actions=("set_fee_floor",),
        max_value=500,
        nonce=1,
        policy_version="p1",
        issued_epoch=1,
        expires_epoch=10,
    )
    book.propose(intent, REQ, epoch=2)
    return book


def _serve(**kwargs: object) -> Iterator[str]:
    c, _ = _cluster()
    c.poll()
    srv = ConsoleServer(("127.0.0.1", 0), c, **kwargs)  # type: ignore[arg-type]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{srv.server_address[1]}"
    finally:
        srv.shutdown()
        srv.server_close()


@pytest.fixture
def unsigned_in() -> Iterator[str]:
    """Default: no sign-in configured, so every request is refused."""
    yield from _serve(tokens=_book())


def _status(url: str, method: str = "GET") -> tuple[int, dict[str, object]]:
    req = urllib.request.Request(url, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def test_no_sign_in_means_403(unsigned_in: str) -> None:
    code, body = _status(f"{unsigned_in}/api/v1/action-tokens")
    assert code == 403
    assert "sign-in" in str(body["error"])
    assert "tokens" not in body


def test_principal_without_read_gets_403() -> None:
    gen = _serve(tokens=_book(), resolve_principal=lambda _h: NOBODY)
    base = next(gen)
    try:
        code, body = _status(f"{base}/api/v1/action-tokens")
        assert code == 403
        assert "read" in str(body["error"])
    finally:
        gen.close()


def test_viewer_reads_tokens_and_audit() -> None:
    gen = _serve(tokens=_book(), resolve_principal=lambda _h: VIEWER)
    base = next(gen)
    try:
        code, body = _status(f"{base}/api/v1/action-tokens")
        assert code == 200
        tokens = body["tokens"]
        assert isinstance(tokens, list) and len(tokens) == 1
        assert tokens[0]["status"] == "pending"
        assert tokens[0]["requester_id"] == "alice"
        audit = body["audit"]
        assert isinstance(audit, list) and audit[0]["kind"] == "proposed"
    finally:
        gen.close()


def test_no_book_returns_empty_lists() -> None:
    gen = _serve(resolve_principal=lambda _h: VIEWER)
    base = next(gen)
    try:
        code, body = _status(f"{base}/api/v1/action-tokens")
        assert code == 200
        assert body == {"tokens": [], "audit": []}
    finally:
        gen.close()


def test_route_refuses_every_write() -> None:
    gen = _serve(tokens=_book(), resolve_principal=lambda _h: VIEWER)
    base = next(gen)
    try:
        for method in ("POST", "PUT", "DELETE"):
            code, _ = _status(f"{base}/api/v1/action-tokens", method=method)
            assert code == 405, method
    finally:
        gen.close()


def test_corrupt_book_file_fails_loudly(tmp_path: pathlib.Path) -> None:
    """A damaged file must stop startup; an empty book would hide the history."""
    bad = tmp_path / "tokens.json"
    bad.write_text("{not json", encoding="utf-8")
    with pytest.raises(ValueError):
        ActionTokenBook(path=bad)


# ---------- proxy identity (sso.py) --------------------------------------

from agentnet.console.sso import ProxyIdentity, load_roles  # noqa: E402


def _get_as(url: str, user: str | None) -> tuple[int, dict[str, object]]:
    req = urllib.request.Request(url)
    if user is not None:
        req.add_header("X-Auth-User", user)
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def test_header_from_trusted_proxy_grants_the_listed_role() -> None:
    ident = ProxyIdentity(frozenset({"127.0.0.1"}), {"vic": frozenset({Role.VIEWER})})
    gen = _serve(tokens=_book(), resolve_principal=ident)
    base = next(gen)
    try:
        code, _ = _get_as(f"{base}/api/v1/action-tokens", "vic")
        assert code == 200
        code, _ = _get_as(f"{base}/api/v1/action-tokens", "stranger")
        assert code == 403  # not in the roles file
        code, _ = _get_as(f"{base}/api/v1/action-tokens", None)
        assert code == 403  # no header
    finally:
        gen.close()


def test_header_from_an_untrusted_address_is_ignored() -> None:
    ident = ProxyIdentity(frozenset({"10.9.9.9"}), {"vic": frozenset({Role.APPROVER})})
    gen = _serve(tokens=_book(), resolve_principal=ident)
    base = next(gen)
    try:
        code, _ = _get_as(f"{base}/api/v1/action-tokens", "vic")
        assert code == 403  # the caller is 127.0.0.1, not a listed proxy
    finally:
        gen.close()


def test_no_trusted_proxies_means_nobody_gets_in() -> None:
    ident = ProxyIdentity(frozenset(), {"vic": frozenset({Role.APPROVER})})
    gen = _serve(tokens=_book(), resolve_principal=ident)
    base = next(gen)
    try:
        code, _ = _get_as(f"{base}/api/v1/action-tokens", "vic")
        assert code == 403
    finally:
        gen.close()


def test_roles_file_rejects_unknown_roles(tmp_path: pathlib.Path) -> None:
    good = tmp_path / "good.json"
    good.write_text(json.dumps({"ana": ["approver"]}), encoding="utf-8")
    assert load_roles(good) == {"ana": frozenset({Role.APPROVER})}
    typo = tmp_path / "typo.json"
    typo.write_text(json.dumps({"ana": ["aproover"]}), encoding="utf-8")
    with pytest.raises(ValueError, match="unknown role"):
        load_roles(typo)


def test_roles_file_change_takes_effect_without_restart(tmp_path: pathlib.Path) -> None:
    from agentnet.console.sso import RolesFile

    roles = tmp_path / "roles.json"
    roles.write_text(json.dumps({"vic": ["viewer"]}), encoding="utf-8")
    ident = ProxyIdentity(frozenset({"127.0.0.1"}), RolesFile(roles))
    gen = _serve(tokens=_book(), resolve_principal=ident)
    base = next(gen)
    try:
        assert _get_as(f"{base}/api/v1/action-tokens", "vic")[0] == 200
        roles.write_text("{}", encoding="utf-8")  # revoke: the size changes, so it is re-read
        assert _get_as(f"{base}/api/v1/action-tokens", "vic")[0] == 403
        roles.write_text("{not json", encoding="utf-8")  # unreadable: grant nobody
        assert _get_as(f"{base}/api/v1/action-tokens", "vic")[0] == 403
        roles.write_text(json.dumps({"vic": ["viewer"]}), encoding="utf-8")  # fixed again
        assert _get_as(f"{base}/api/v1/action-tokens", "vic")[0] == 200
    finally:
        gen.close()


def test_missing_roles_file_grants_nobody(tmp_path: pathlib.Path) -> None:
    from agentnet.console.sso import RolesFile

    ident = ProxyIdentity(frozenset({"127.0.0.1"}), RolesFile(tmp_path / "gone.json"))
    gen = _serve(tokens=_book(), resolve_principal=ident)
    base = next(gen)
    try:
        assert _get_as(f"{base}/api/v1/action-tokens", "vic")[0] == 403
    finally:
        gen.close()


def test_idle_connection_is_dropped_after_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    import socket

    from agentnet.console.server import _Handler

    monkeypatch.setattr(_Handler, "timeout", 0.3)
    gen = _serve(tokens=_book())
    base = next(gen)
    host, port = base.removeprefix("http://").split(":")
    try:
        with socket.create_connection((host, int(port)), timeout=5) as s:
            # Send nothing. The server should close its side after about 0.3 s.
            assert s.recv(1) == b""
    finally:
        gen.close()
