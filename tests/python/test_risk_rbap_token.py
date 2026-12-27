"""Tests for the risk engine, RBAP and the ActionToken book. Pure Python: they do
not need the native ``_chain`` module."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from agentnet.action_token import (
    ActionTokenBook,
    ActionTokenError,
    Intent,
    TokenStatus,
)
from agentnet.rbap import Permission, PermissionDenied, Principal, Role, require
from agentnet.risk import RiskDecision, RiskEngine, RiskParams

# ---------- RBAP ----------------------------------------------------------


def test_viewer_cannot_request_or_approve():
    viewer = Principal("v", frozenset({Role.VIEWER}))
    assert viewer.can(Permission.READ)
    assert not viewer.can(Permission.REQUEST)
    with pytest.raises(PermissionDenied):
        require(viewer, Permission.APPROVE)


def test_unknown_role_grants_nothing():
    nobody = Principal("x", frozenset({"root"}))  # type: ignore[arg-type]
    assert nobody.permissions() == frozenset()


def test_empty_principal_id_rejected():
    with pytest.raises(ValueError):
        Principal("", frozenset({Role.VIEWER}))


# ---------- Risk engine ---------------------------------------------------


def _engine(limit: int = 1000, stake_bp: int = 10_000) -> RiskEngine:
    return RiskEngine(RiskParams(limit, stake_multiplier_bp=stake_bp))


def test_stake_multiplier_scales_all_caps():
    e = _engine(limit=1000, stake_bp=8_000)
    assert e.per_tx_cap == 800
    assert e.autonomous_cap == 80
    assert e.hard_cap == 4000


def test_stake_multiplier_out_of_band_rejected():
    with pytest.raises(ValueError):
        RiskParams(1000, stake_multiplier_bp=7_999)
    with pytest.raises(ValueError):
        RiskParams(1000, stake_multiplier_bp=12_001)


def test_per_tx_cap_rejects():
    e = _engine(1000)
    assert e.review(1001, epoch=1, human_approved=True) is RiskDecision.REJECT
    # 1000 is within the per-tx cap but above the autonomous cap, so an
    # autonomous 1000 goes to approval rather than being allowed.
    assert e.review(1000, epoch=1) is RiskDecision.AWAITING_APPROVAL
    assert e.review(1000, epoch=1, human_approved=True) is RiskDecision.ALLOW


def test_autonomous_epoch_cap_goes_to_approval():
    e = _engine(1000)  # autonomous cap 100 per epoch
    e.commit(e.review(100, 5), 100, 5)
    assert e.review(1, 5) is RiskDecision.AWAITING_APPROVAL
    # A new epoch has its own autonomous budget.
    assert e.review(100, 6) is RiskDecision.ALLOW


def test_human_approved_spend_skips_autonomous_cap_but_counts_to_hard_cap():
    e = _engine(1000)  # hard cap 5000
    for _ in range(5):
        decision = e.review(1000, 1, human_approved=True)
        assert decision is RiskDecision.ALLOW
        e.commit(decision, 1000, 1, human_approved=True)
    assert e.window_total(1) == 5000  # exactly the hard cap: still allowed
    assert e.autonomous_spent(1) == 0  # human spend never touches the autonomous budget
    assert e.review(1, 1, human_approved=True) is RiskDecision.JAIL  # 5001 > cap


def test_hard_cap_jails_and_stays_jailed():
    e = _engine(1000)  # hard cap 5000
    for epoch in range(1, 5):
        e.commit(e.review(1000, epoch, human_approved=True), 1000, epoch, human_approved=True)
    assert e.review(1000, 5, human_approved=True) is RiskDecision.ALLOW
    e.commit(RiskDecision.ALLOW, 1000, 5, human_approved=True)  # total 5000, at the cap
    decision = e.review(1, 5, human_approved=True)
    assert decision is RiskDecision.JAIL
    e.commit(decision, 1, 5, human_approved=True)
    assert e.jailed
    assert e.review(1, 6, human_approved=True) is RiskDecision.REJECT


def test_window_is_rolling_and_pruned():
    e = _engine(1000)  # hard cap 5000 over 24 epochs
    e.commit(e.review(900, 1, human_approved=True), 900, 1, human_approved=True)
    assert e.window_total(24) == 900  # epoch 1 still inside window ending at 24
    assert e.window_total(25) == 0  # epoch 1 has left it
    e.commit(RiskDecision.ALLOW, 0, 30)  # any commit prunes old buckets
    assert 1 not in e._buckets


def test_negative_amount_rejected():
    with pytest.raises(ValueError):
        _engine().review(-1, 1)


# ---------- ActionToken book ---------------------------------------------

SIG_OK = "good"


def _verifier(approver: str, digest: bytes, sig: str) -> bool:
    return sig == SIG_OK and len(digest) == 32


def _intent(nonce: int = 1, expires: int = 10) -> Intent:
    return Intent(
        agent_id="agent-1",
        subject_tx_hash="ab" * 32,
        chain_id="devnet-1",
        allowed_actions=("set_fee_floor",),
        max_value=500,
        nonce=nonce,
        policy_version="p1",
        issued_epoch=1,
        expires_epoch=expires,
    )


REQ = Principal("alice", frozenset({Role.REQUESTER}))
APP1 = Principal("bob", frozenset({Role.APPROVER}))
APP2 = Principal("carol", frozenset({Role.APPROVER}))


def test_two_approvals_authorize_and_audit_is_kept():
    book = ActionTokenBook(verifier=_verifier)
    tok = book.propose(_intent(), REQ, epoch=2)
    book.approve(tok.token_id, APP1, SIG_OK, "checked fee step", 2)
    assert book.status(tok.token_id, 2) is TokenStatus.PENDING
    book.approve(tok.token_id, APP2, SIG_OK, "checked fee step", 2)
    assert book.status(tok.token_id, 2) is TokenStatus.AUTHORIZED
    kinds = [e.kind for e in book.audit_log()]
    assert kinds == ["proposed", "approved", "approved"]


def test_requester_cannot_approve_own_request():
    book = ActionTokenBook(verifier=_verifier, required_approvals=1)
    tok = book.propose(_intent(), REQ, epoch=2)
    self_approver = Principal("alice", frozenset({Role.APPROVER}))
    with pytest.raises(ActionTokenError, match="own request"):
        book.approve(tok.token_id, self_approver, SIG_OK, "r", 2)


def test_same_approver_counts_once():
    book = ActionTokenBook(verifier=_verifier)
    tok = book.propose(_intent(), REQ, epoch=2)
    book.approve(tok.token_id, APP1, SIG_OK, "r", 2)
    with pytest.raises(ActionTokenError, match="counts once"):
        book.approve(tok.token_id, APP1, SIG_OK, "r", 2)


def test_default_verifier_fails_closed():
    book = ActionTokenBook()  # rejects every signature
    tok = book.propose(_intent(), REQ, epoch=2)
    with pytest.raises(ActionTokenError, match="does not verify"):
        book.approve(tok.token_id, APP1, SIG_OK, "r", 2)


def test_approval_needs_reason_and_permission():
    book = ActionTokenBook(verifier=_verifier)
    tok = book.propose(_intent(), REQ, epoch=2)
    with pytest.raises(ActionTokenError, match="reason"):
        book.approve(tok.token_id, APP1, SIG_OK, "   ", 2)
    with pytest.raises(PermissionDenied):
        book.approve(tok.token_id, REQ, SIG_OK, "r", 2)


def test_expiry_is_by_epoch():
    book = ActionTokenBook(verifier=_verifier)
    tok = book.propose(_intent(expires=5), REQ, epoch=2)
    assert book.status(tok.token_id, 5) is TokenStatus.PENDING
    assert book.status(tok.token_id, 6) is TokenStatus.EXPIRED
    with pytest.raises(ActionTokenError, match="expired"):
        book.approve(tok.token_id, APP1, SIG_OK, "r", 6)


def test_nonce_and_duplicate_intent_are_refused():
    book = ActionTokenBook(verifier=_verifier)
    book.propose(_intent(nonce=7), REQ, epoch=2)
    with pytest.raises(ActionTokenError, match="nonce already used"):
        book.propose(_intent(nonce=7), REQ, epoch=2)  # identical intent: same nonce
    other = Intent(**{**_intent(nonce=7).__dict__, "max_value": 501})
    with pytest.raises(ActionTokenError, match="nonce already used"):
        book.propose(other, REQ, epoch=2)


def test_reject_and_revoke_need_reasons_and_states():
    book = ActionTokenBook(verifier=_verifier)
    tok = book.propose(_intent(), REQ, epoch=2)
    with pytest.raises(ActionTokenError, match="reason"):
        book.reject(tok.token_id, APP1, "", 2)
    book.reject(tok.token_id, APP1, "not needed", 2)
    assert book.status(tok.token_id, 2) is TokenStatus.REJECTED
    with pytest.raises(ActionTokenError, match="not pending"):
        book.approve(tok.token_id, APP2, SIG_OK, "r", 2)


def test_revoke_authorized_token():
    book = ActionTokenBook(verifier=_verifier)
    tok = book.propose(_intent(), REQ, epoch=2)
    book.approve(tok.token_id, APP1, SIG_OK, "r", 2)
    book.approve(tok.token_id, APP2, SIG_OK, "r", 2)
    with pytest.raises(PermissionDenied):
        book.revoke(tok.token_id, REQ, "x", 3)
    book.revoke(tok.token_id, APP1, "changed mind", 3)
    assert book.status(tok.token_id, 3) is TokenStatus.REVOKED


def test_state_survives_restart(tmp_path: Path):
    path = tmp_path / "tokens.json"
    book = ActionTokenBook(verifier=_verifier, path=path)
    tok = book.propose(_intent(), REQ, epoch=2)
    book.approve(tok.token_id, APP1, SIG_OK, "r", 2)

    reloaded = ActionTokenBook(verifier=_verifier, path=path)
    assert reloaded.get(tok.token_id).approvals[0].approver_id == "bob"
    reloaded.approve(tok.token_id, APP2, SIG_OK, "r", 2)
    assert reloaded.status(tok.token_id, 2) is TokenStatus.AUTHORIZED
    assert json.loads(path.read_text(encoding="utf-8"))["tokens"]


def test_intent_digest_is_stable_and_covers_every_field():
    a = _intent()
    b = Intent(**{**a.__dict__, "policy_version": "p2"})
    assert a.digest() == _intent().digest()
    assert a.digest() != b.digest()


# ---------- hardening: commit, file checks, write failures ---------------


def test_commit_refuses_negative_amount():
    e = _engine()
    with pytest.raises(ValueError):
        e.commit(RiskDecision.ALLOW, -4000, 1)
    assert e.window_total(1) == 0


def test_commit_refuses_allow_that_review_would_not_give():
    e = _engine()  # per-transaction cap is 1000
    with pytest.raises(ValueError):
        e.commit(RiskDecision.ALLOW, 5000, 1)
    assert e.window_total(1) == 0


def test_hand_edited_authorized_status_is_refused(tmp_path: Path):
    path = tmp_path / "tokens.json"
    book = ActionTokenBook(verifier=_verifier, path=path)
    book.propose(_intent(), REQ, epoch=2)
    data = json.loads(path.read_text(encoding="utf-8"))
    data["tokens"][0]["status"] = "authorized"
    path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(ActionTokenError):
        ActionTokenBook(verifier=_verifier, path=path)


def test_forged_approval_in_file_is_refused(tmp_path: Path):
    path = tmp_path / "tokens.json"
    book = ActionTokenBook(verifier=_verifier, path=path)
    tok = book.propose(_intent(), REQ, epoch=2)
    book.approve(tok.token_id, APP1, SIG_OK, "r", 2)
    data = json.loads(path.read_text(encoding="utf-8"))
    data["tokens"][0]["approvals"][0]["signature"] = "forged"
    path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(ActionTokenError):
        ActionTokenBook(verifier=_verifier, path=path)


def test_edited_intent_no_longer_matches_token_id(tmp_path: Path):
    path = tmp_path / "tokens.json"
    book = ActionTokenBook(verifier=_verifier, path=path)
    book.propose(_intent(), REQ, epoch=2)
    data = json.loads(path.read_text(encoding="utf-8"))
    data["tokens"][0]["intent"]["max_value"] = 10**9
    path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(ActionTokenError):
        ActionTokenBook(verifier=_verifier, path=path)


def test_failed_write_leaves_memory_unchanged(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    book = ActionTokenBook(verifier=_verifier, path=tmp_path / "tokens.json")
    tok = book.propose(_intent(), REQ, epoch=2)

    def disk_full(self: ActionTokenBook) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(ActionTokenBook, "_save", disk_full)
    with pytest.raises(OSError):
        book.approve(tok.token_id, APP1, SIG_OK, "r", 2)
    stored = book.get(tok.token_id)
    assert stored.approvals == []
    assert stored.status is TokenStatus.PENDING
    assert len(book.audit_log()) == 1
