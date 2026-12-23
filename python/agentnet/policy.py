from __future__ import annotations

from dataclasses import dataclass, field

from agentnet.actions import Action, AddValidator, RemoveValidator, SetFeeFloor
from agentnet.metrics import ChainMetrics


@dataclass(frozen=True)
class PolicyLimits:
    min_fee_floor: int = 1
    max_fee_floor: int = 1_000
    #: A single change may at most multiply or divide the floor by this.
    max_fee_step_factor: float = 2.0
    #: Never shrink the validator set below this many members.
    min_validators: int = 3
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

    The policy is deterministic and holds no model: it is the part of the
    system that has to be right even when an agent is wrong or compromised.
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
        if len(m.validators) - 1 < lim.min_validators:
            return Decision(False, f"set would drop below {lim.min_validators} validators")
        recent = [t for t in self._removals_ms if now_ms - t < lim.removal_window_ms]
        if len(recent) >= lim.max_removals_per_window:
            return Decision(False, "removal rate limit reached")
        return Decision(True, "within removal limits")

    def _add(self, a: AddValidator, m: ChainMetrics) -> Decision:
        if a.address in m.validators:
            return Decision(False, "already a validator")
        if a.address not in self.limits.validator_allowlist:
            return Decision(False, "address is not on the validator allowlist")
        return Decision(True, "allowlisted")
