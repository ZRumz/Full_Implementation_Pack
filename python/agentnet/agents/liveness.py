from __future__ import annotations

from dataclasses import dataclass, field

from agentnet.actions import Action, RemoveValidator
from agentnet.metrics import ChainMetrics


@dataclass
class LivenessAgent:
    """Proposes removing a validator that keeps missing its slot.

    Under round-robin proof of authority one silent validator halts the
    chain. If the tip is older than ``stall_ms`` for ``strikes`` consecutive
    observations while the same validator holds the next slot, the agent
    proposes removing it.
    """

    stall_ms: int = 10_000
    strikes: int = 3
    name: str = "liveness"
    _stalled_on: str | None = field(default=None, repr=False)
    _count: int = field(default=0, repr=False)

    def observe(self, metrics: ChainMetrics, now_ms: int) -> list[Action]:
        if now_ms - metrics.tip_timestamp_ms < self.stall_ms:
            self._stalled_on, self._count = None, 0
            return []
        if metrics.next_proposer != self._stalled_on:
            self._stalled_on, self._count = metrics.next_proposer, 0
        self._count += 1
        if self._count < self.strikes:
            return []
        self._count = 0
        stalled_for = now_ms - metrics.tip_timestamp_ms
        return [
            RemoveValidator(
                metrics.next_proposer,
                reason=f"missed slot at height {metrics.height + 1}; no block for {stalled_for} ms",
            )
        ]
