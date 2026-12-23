from __future__ import annotations

from typing import Protocol

from agentnet.actions import Action, AddValidator, RemoveValidator, SetFeeFloor
from agentnet.metrics import ChainMetrics


class ChainAdapter(Protocol):
    """What the coordinator needs from a chain: read metrics, apply actions."""

    def metrics(self) -> ChainMetrics: ...

    def apply(self, action: Action) -> None: ...


class RustChainAdapter:
    """Adapter over the in-process Rust ledger (``agentnet._chain.Chain``)."""

    def __init__(self, chain: object) -> None:
        self.chain = chain

    def metrics(self) -> ChainMetrics:
        return ChainMetrics.from_json(self.chain.metrics_json())  # type: ignore[attr-defined]

    def apply(self, action: Action) -> None:
        c = self.chain
        if isinstance(action, SetFeeFloor):
            c.set_fee_floor(action.floor)  # type: ignore[attr-defined]
        elif isinstance(action, RemoveValidator):
            c.remove_validator(action.address)  # type: ignore[attr-defined]
        elif isinstance(action, AddValidator):
            c.add_validator(action.address)  # type: ignore[attr-defined]
        else:  # pragma: no cover - guarded by Policy
            raise TypeError(f"unsupported action {action!r}")
