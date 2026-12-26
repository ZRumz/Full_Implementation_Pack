"""ActionToken book for the operator console (ARCH-BASELINE-002, 6.2, 6.3, 17.5).

An ActionToken authorises one canonical intent once enough distinct approvers
have signed it with their own keys. The console never holds a key: a signature
is produced elsewhere, and this module only verifies it through an injected
``verifier``. The default verifier rejects everything, so the book fails closed.

What this module does NOT do: it does not submit the token to the chain. The
token reaches execution only through a path that does not exist yet
(ARCH-BASELINE-002, 17.8). Reaching AUTHORIZED here means "approved", not
"done".

Time is the epoch index supplied by the caller, never a local clock
(ARCH-BASELINE-002, 4.5).
"""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any

from agentnet.rbap import Permission, Principal, require

Verifier = Callable[[str, bytes, str], bool]
"""``verifier(approver_id, intent_digest, signature_hex) -> bool``."""


def _reject_all(_approver: str, _digest: bytes, _sig: str) -> bool:
    return False


class TokenStatus(str, Enum):
    PENDING = "pending"
    AUTHORIZED = "authorized"
    REJECTED = "rejected"
    REVOKED = "revoked"
    EXPIRED = "expired"


class ActionTokenError(ValueError):
    """A request broke a rule: unknown token, wrong state, bad signature, expired."""


@dataclass(frozen=True)
class Intent:
    """The canonical intent an approver signs (ARCH-BASELINE-002, 6.2). Fields
    are fixed; the payload cannot change after signing because the digest
    covers all of them."""

    agent_id: str
    subject_tx_hash: str
    chain_id: str
    allowed_actions: tuple[str, ...]
    max_value: int
    nonce: int
    policy_version: str
    issued_epoch: int
    expires_epoch: int

    def __post_init__(self) -> None:
        if not self.agent_id or not self.chain_id or not self.policy_version:
            raise ActionTokenError("agent_id, chain_id and policy_version are required")
        if not self.allowed_actions:
            raise ActionTokenError("allowed_actions must not be empty")
        if self.max_value < 0 or self.nonce < 0:
            raise ActionTokenError("max_value and nonce must be non-negative")
        if self.expires_epoch < self.issued_epoch:
            raise ActionTokenError("expires_epoch is before issued_epoch")

    def canonical_bytes(self) -> bytes:
        body = {
            "agent_id": self.agent_id,
            "allowed_actions": list(self.allowed_actions),
            "chain_id": self.chain_id,
            "expires_epoch": self.expires_epoch,
            "issued_epoch": self.issued_epoch,
            "max_value": self.max_value,
            "nonce": self.nonce,
            "policy_version": self.policy_version,
            "subject_tx_hash": self.subject_tx_hash,
        }
        return json.dumps(body, sort_keys=True, separators=(",", ":")).encode()

    def digest(self) -> bytes:
        return hashlib.sha256(self.canonical_bytes()).digest()


@dataclass(frozen=True)
class Approval:
    approver_id: str
    signature: str
    reason: str
    epoch: int


@dataclass
class ActionToken:
    token_id: str  # hex of the intent digest, so the same intent cannot get two ids
    intent: Intent
    requester_id: str
    status: TokenStatus = TokenStatus.PENDING
    approvals: list[Approval] = field(default_factory=list)
    decided_reason: str = ""


@dataclass(frozen=True)
class AuditEntry:
    kind: str  # proposed | approved | rejected | revoked
    actor: str
    token_id: str
    reason: str
    policy_version: str
    epoch: int


class ActionTokenBook:
    """Holds tokens and their audit log. With ``path`` set, every change is
    written to disk before the call returns, so a restart keeps the state."""

    def __init__(
        self,
        *,
        required_approvals: int = 2,
        verifier: Verifier = _reject_all,
        path: Path | None = None,
    ) -> None:
        if required_approvals < 1:
            raise ValueError("required_approvals must be at least 1")
        self.required_approvals = required_approvals
        self.verifier = verifier
        self.path = path
        self._tokens: dict[str, ActionToken] = {}
        self._audit: list[AuditEntry] = []
        if path is not None and path.exists():
            self._load(path)

    # ----- queries -------------------------------------------------------

    def get(self, token_id: str, epoch: int) -> ActionToken:
        token = self._tokens.get(token_id)
        if token is None:
            raise ActionTokenError(f"unknown token {token_id}")
        return token

    def status(self, token_id: str, epoch: int) -> TokenStatus:
        token = self.get(token_id, epoch)
        if token.status in (TokenStatus.PENDING, TokenStatus.AUTHORIZED) and (
            epoch > token.intent.expires_epoch
        ):
            return TokenStatus.EXPIRED
        return token.status

    def audit_log(self) -> tuple[AuditEntry, ...]:
        return tuple(self._audit)

    # ----- commands ------------------------------------------------------

    def propose(self, intent: Intent, requester: Principal, epoch: int) -> ActionToken:
        require(requester, Permission.REQUEST)
        if epoch > intent.expires_epoch:
            raise ActionTokenError("intent already expired")
        if any(
            t.intent.agent_id == intent.agent_id and t.intent.nonce == intent.nonce
            for t in self._tokens.values()
        ):
            raise ActionTokenError("nonce already used by this agent")
        token_id = intent.digest().hex()
        if token_id in self._tokens:
            raise ActionTokenError("this exact intent was already proposed")
        token = ActionToken(token_id=token_id, intent=intent, requester_id=requester.id)
        self._tokens[token_id] = token
        self._log("proposed", requester.id, token, "", epoch)
        self._save()
        return token

    def approve(
        self,
        token_id: str,
        approver: Principal,
        signature: str,
        reason: str,
        epoch: int,
    ) -> ActionToken:
        require(approver, Permission.APPROVE)
        token = self._open_token(token_id, epoch)
        if approver.id == token.requester_id:
            raise ActionTokenError("a requester cannot approve their own request")
        if any(a.approver_id == approver.id for a in token.approvals):
            raise ActionTokenError("this approver already signed; each person counts once")
        if not reason.strip():
            raise ActionTokenError("a reason is required")
        if not self.verifier(approver.id, token.intent.digest(), signature):
            raise ActionTokenError("signature does not verify for this intent")
        token.approvals.append(Approval(approver.id, signature, reason, epoch))
        self._log("approved", approver.id, token, reason, epoch)
        if len(token.approvals) >= self.required_approvals:
            token.status = TokenStatus.AUTHORIZED
        self._save()
        return token

    def reject(self, token_id: str, approver: Principal, reason: str, epoch: int) -> ActionToken:
        require(approver, Permission.APPROVE)
        token = self._open_token(token_id, epoch)
        if not reason.strip():
            raise ActionTokenError("a reason is required")
        token.status = TokenStatus.REJECTED
        token.decided_reason = reason
        self._log("rejected", approver.id, token, reason, epoch)
        self._save()
        return token

    def revoke(self, token_id: str, actor: Principal, reason: str, epoch: int) -> ActionToken:
        require(actor, Permission.REVOKE)
        token = self.get(token_id, epoch)
        if token.status not in (TokenStatus.PENDING, TokenStatus.AUTHORIZED):
            raise ActionTokenError(f"cannot revoke a token that is {token.status.value}")
        if not reason.strip():
            raise ActionTokenError("a reason is required")
        token.status = TokenStatus.REVOKED
        token.decided_reason = reason
        self._log("revoked", actor.id, token, reason, epoch)
        self._save()
        return token

    # ----- internals -----------------------------------------------------

    def _open_token(self, token_id: str, epoch: int) -> ActionToken:
        token = self.get(token_id, epoch)
        if token.status is not TokenStatus.PENDING:
            raise ActionTokenError(f"token is {token.status.value}, not pending")
        if epoch > token.intent.expires_epoch:
            raise ActionTokenError("token expired")
        return token

    def _log(
        self, kind: str, actor: str, token: ActionToken, reason: str, epoch: int
    ) -> None:
        self._audit.append(
            AuditEntry(kind, actor, token.token_id, reason, token.intent.policy_version, epoch)
        )

    def _save(self) -> None:
        if self.path is None:
            return
        data = {
            "tokens": [_token_to_dict(t) for t in self._tokens.values()],
            "audit": [vars(e) for e in self._audit],
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        with tmp.open("w", encoding="utf-8") as fh:
            json.dump(data, fh, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.path)  # atomic: a crash leaves the old file, never a cut one

    def _load(self, path: Path) -> None:
        data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
        for raw in data["tokens"]:
            token = _token_from_dict(raw)
            self._tokens[token.token_id] = token
        self._audit = [AuditEntry(**e) for e in data["audit"]]


def _token_to_dict(t: ActionToken) -> dict[str, Any]:
    intent = vars(t.intent).copy()
    intent["allowed_actions"] = list(t.intent.allowed_actions)
    return {
        "token_id": t.token_id,
        "intent": intent,
        "requester_id": t.requester_id,
        "status": t.status.value,
        "approvals": [vars(a) for a in t.approvals],
        "decided_reason": t.decided_reason,
    }


def _token_from_dict(d: dict[str, Any]) -> ActionToken:
    intent = dict(d["intent"])
    intent["allowed_actions"] = tuple(intent["allowed_actions"])
    return ActionToken(
        token_id=d["token_id"],
        intent=Intent(**intent),
        requester_id=d["requester_id"],
        status=TokenStatus(d["status"]),
        approvals=[Approval(**a) for a in d["approvals"]],
        decided_reason=d["decided_reason"],
    )
