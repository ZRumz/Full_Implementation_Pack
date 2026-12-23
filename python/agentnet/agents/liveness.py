from __future__ import annotations

from dataclasses import dataclass, field

from agentnet.actions import Action, RemoveValidator
from agentnet.metrics import ChainMetrics


@dataclass
class LivenessAgent:
    """Proposes removing a validator that keeps missing its slots.

    The chain records, for each validator, how many of its slots in a row
    went by without a block from it. Every node computes the same numbers
    from the same blocks, so the agents of different validators reach the
    same conclusion and their votes add up on chain.
    """

    max_missed: int = 3
    #: Do not propose the same removal again within this time.
    cooldown_ms: int = 30_000
    name: str = "liveness"
    _proposed_at: dict[str, int] = field(default_factory=dict, repr=False)

    def observe(self, metrics: ChainMetrics, now_ms: int) -> list[Action]:
        out: list[Action] = []
        for v in metrics.validators:
            missed = metrics.missed_in_a_row.get(v, 0)
            if missed < self.max_missed:
                continue
            last = self._proposed_at.get(v)
            if last is not None and now_ms - last < self.cooldown_ms:
                continue
            self._proposed_at[v] = now_ms
            out.append(RemoveValidator(v, reason=f"missed its last {missed} slots"))
        return out
