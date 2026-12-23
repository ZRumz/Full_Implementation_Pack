from __future__ import annotations

from dataclasses import dataclass

from agentnet.actions import Action, SetFeeFloor
from agentnet.metrics import ChainMetrics


@dataclass
class FeeAgent:
    """Raises the fee floor when the mempool is congested and lowers it back
    toward ``base_floor`` once pressure eases."""

    high_water: float = 0.8
    low_water: float = 0.2
    step: float = 1.5
    base_floor: int = 1
    name: str = "fee"

    def observe(self, metrics: ChainMetrics, now_ms: int) -> list[Action]:
        u = metrics.mempool_utilization
        floor = metrics.fee_floor
        if u >= self.high_water:
            new = max(floor + 1, int(floor * self.step))
            return [SetFeeFloor(new, reason=f"mempool {u:.0%} full")]
        if u <= self.low_water and floor > self.base_floor:
            new = max(self.base_floor, int(floor / self.step))
            return [SetFeeFloor(new, reason=f"mempool {u:.0%} full; easing")]
        return []
