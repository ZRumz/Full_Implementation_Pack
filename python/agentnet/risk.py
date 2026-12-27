"""Three-tier risk limits for an agent (ARCH-BASELINE-002, 6.5).

All amounts are integers in the base unit of ``execution_risk_limit``. Shares
are basis points (1/10000), so nothing here uses floats or a wall clock: the
same inputs give the same decision on every node.

Tiers, all measured against the stake-adjusted limit:

1. Per-transaction cap (= the effective limit): above it, REJECT.
2. Autonomous cap per epoch (10%): autonomous spend above it goes to
   AWAITING_APPROVAL. Human-approved spend does not count here.
3. Hard rolling cap (5x over a 24-epoch window, human-approved spend
   included): above it, JAIL. The agent stays jailed until someone clears it;
   this module does not implement unjail (see ``commit``).

Stake multiplier: 0.8x to 1.2x, applied first, then all three caps use the
effective limit.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

BASIS = 10_000
STAKE_MIN_BP = 8_000
STAKE_MAX_BP = 12_000


class RiskDecision(str, Enum):
    ALLOW = "allow"
    AWAITING_APPROVAL = "awaiting_approval"
    REJECT = "reject"
    JAIL = "jail"


@dataclass(frozen=True)
class RiskParams:
    execution_risk_limit: int
    stake_multiplier_bp: int = BASIS
    autonomous_epoch_bp: int = 1_000  # 10%
    hard_multiple: int = 5
    window_epochs: int = 24

    def __post_init__(self) -> None:
        if self.execution_risk_limit <= 0:
            raise ValueError("execution_risk_limit must be positive")
        if not STAKE_MIN_BP <= self.stake_multiplier_bp <= STAKE_MAX_BP:
            raise ValueError("stake multiplier must be between 0.8x and 1.2x")
        if not 0 < self.autonomous_epoch_bp <= BASIS:
            raise ValueError("autonomous_epoch_bp must be in (0, 10000]")
        if self.hard_multiple < 1 or self.window_epochs < 1:
            raise ValueError("hard_multiple and window_epochs must be at least 1")

    @property
    def effective_limit(self) -> int:
        return self.execution_risk_limit * self.stake_multiplier_bp // BASIS


@dataclass
class _Bucket:
    autonomous: int = 0
    total: int = 0


@dataclass
class RiskEngine:
    params: RiskParams
    jailed: bool = False
    _buckets: dict[int, _Bucket] = field(default_factory=dict)

    @property
    def per_tx_cap(self) -> int:
        return self.params.effective_limit

    @property
    def autonomous_cap(self) -> int:
        return self.params.effective_limit * self.params.autonomous_epoch_bp // BASIS

    @property
    def hard_cap(self) -> int:
        return self.params.effective_limit * self.params.hard_multiple

    def window_total(self, epoch: int) -> int:
        """Spend in the ring buffer for the window that ends at ``epoch``."""
        start = epoch - self.params.window_epochs + 1
        return sum(b.total for e, b in self._buckets.items() if start <= e <= epoch)

    def autonomous_spent(self, epoch: int) -> int:
        bucket = self._buckets.get(epoch)
        return bucket.autonomous if bucket else 0

    def review(self, amount: int, epoch: int, human_approved: bool = False) -> RiskDecision:
        """Decide without changing state."""
        if amount < 0:
            raise ValueError("amount must be non-negative")
        if self.jailed:
            return RiskDecision.REJECT
        if amount > self.per_tx_cap:
            return RiskDecision.REJECT
        if self.window_total(epoch) + amount > self.hard_cap:
            return RiskDecision.JAIL
        if not human_approved and self.autonomous_spent(epoch) + amount > self.autonomous_cap:
            return RiskDecision.AWAITING_APPROVAL
        return RiskDecision.ALLOW

    def commit(
        self,
        decision: RiskDecision,
        amount: int,
        epoch: int,
        human_approved: bool = False,
    ) -> None:
        """Apply the outcome of :meth:`review`. Only ALLOW spends budget; JAIL
        sets the jailed flag. Unjailing needs an approval and a cooldown that
        this module does not model yet, so ``jailed`` stays set."""
        if amount < 0:
            raise ValueError("amount must be non-negative")
        if (
            decision is RiskDecision.ALLOW
            and self.review(amount, epoch, human_approved) is not RiskDecision.ALLOW
        ):
            raise ValueError("ALLOW does not match review for this amount and epoch")
        self._prune(epoch)
        if decision is RiskDecision.JAIL:
            self.jailed = True
            return
        if decision is not RiskDecision.ALLOW:
            return
        bucket = self._buckets.setdefault(epoch, _Bucket())
        bucket.total += amount
        if not human_approved:
            bucket.autonomous += amount

    def _prune(self, epoch: int) -> None:
        keep_from = epoch - self.params.window_epochs + 1
        for e in [e for e in self._buckets if e < keep_from]:
            del self._buckets[e]
