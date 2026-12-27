from __future__ import annotations

from dataclasses import dataclass, field

from agentnet.actions import (
    Action,
    AddValidator,
    AllowValidator,
    DisallowValidator,
    RemoveValidator,
    SetFeeFloor,
)
from agentnet.metrics import ChainMetrics


@dataclass(frozen=True)
class PolicyLimits:
    min_fee_floor: int = 1
    max_fee_floor: int = 1_000
    #: A single change may at most multiply or divide the floor by this.
    max_fee_step_factor: float = 2.0
    #: Never shrink the validator set below this many members. The chain
    #: enforces its own minimum too (``GovLimits::min_validators``, 4 by
    #: default); the stricter of the two applies here.
    min_validators: int = 4
    #: At most this many removals inside ``removal_window_ms``.
    max_removals_per_window: int = 1
    removal_window_ms: int = 60_000
    #: Only these addresses may be added. Empty means no additions at all.
    validator_allowlist: frozenset[str] = frozenset()


@dataclass(frozen=True)
class Decision:
    approved: bool
    reason: str


@dataclass
class Policy:
    """Hard limits every proposed action must pass.

    The policy is deterministic and holds no model. It is an early filter:
    the chain enforces the validator minimum, the removal window and the
    allowlist itself when it enacts, so a vote signed outside this policy
    still cannot break them.
    """

    limits: PolicyLimits = field(default_factory=PolicyLimits)
    _removals_ms: list[int] = field(default_factory=list)

    def review(self, action: Action, metrics: ChainMetrics, now_ms: int) -> Decision:
        if isinstance(action, SetFeeFloor):
            return self._fee(action, metrics)
        if isinstance(action, RemoveValidator):
            return self._remove(action, metrics, now_ms)
        if isinstance(action, AddValidator):
            return self._add(action, metrics)
        if isinstance(action, AllowValidator | DisallowValidator):
            return Decision(False, "only a human operator may change the validator allowlist")
        return Decision(False, f"unknown action type {type(action).__name__}")

    def record_applied(self, action: Action, now_ms: int) -> None:
        if isinstance(action, RemoveValidator):
            self._removals_ms.append(now_ms)

    def _fee(self, a: SetFeeFloor, m: ChainMetrics) -> Decision:
        lim = self.limits
        if not lim.min_fee_floor <= a.floor <= lim.max_fee_floor:
            return Decision(
                False, f"floor {a.floor} outside [{lim.min_fee_floor}, {lim.max_fee_floor}]"
            )
        if a.floor == m.fee_floor:
            return Decision(False, "no change")
        current = max(m.fee_floor, 1)
        ratio = a.floor / current if a.floor > current else current / max(a.floor, 1)
        if ratio > lim.max_fee_step_factor:
            return Decision(False, f"step x{ratio:.2f} exceeds x{lim.max_fee_step_factor}")
        return Decision(True, "within fee limits")

    def _remove(self, a: RemoveValidator, m: ChainMetrics, now_ms: int) -> Decision:
        lim = self.limits
        if a.address not in m.validators:
            return Decision(False, "not a validator")
        minimum = max(lim.min_validators, m.min_validators)
        if len(m.validators) - 1 < minimum:
            return Decision(False, f"set would drop below {minimum} validators")
        if m.last_removal_height is not None and (
            m.height + 1 < m.last_removal_height + m.removal_window_blocks
        ):
            return Decision(False, "the chain's removal window has not ended")
        recent = [t for t in self._removals_ms if now_ms - t < lim.removal_window_ms]
        if len(recent) >= lim.max_removals_per_window:
            return Decision(False, "removal rate limit reached")
        return Decision(True, "within removal limits")

    def _add(self, a: AddValidator, m: ChainMetrics) -> Decision:
        if a.address in m.validators:
            return Decision(False, "already a validator")
        if a.address not in self.limits.validator_allowlist:
            return Decision(False, "address is not on the validator allowlist")
        if a.address not in m.validator_allowlist:
            return Decision(False, "address is not on the on-chain validator allowlist")
        return Decision(True, "allowlisted")
