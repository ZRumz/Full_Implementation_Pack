from __future__ import annotations

from typing import Protocol

from agentnet.actions import Action
from agentnet.metrics import ChainMetrics


class Agent(Protocol):
    """An agent watches metrics and proposes actions; it never applies them."""

    name: str

    def observe(self, metrics: ChainMetrics, now_ms: int) -> list[Action]: ...
