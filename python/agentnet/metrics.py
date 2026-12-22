from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ChainMetrics:
    """Snapshot of chain health, mirroring ``chain_core::ChainMetrics``."""

    height: int
    tip_hash: str
    tip_timestamp_ms: int
    mempool_size: int
    mempool_capacity: int
    fee_floor: int
    max_block_txs: int
    validators: tuple[str, ...]
    next_proposer: str
    blocks_by_proposer: dict[str, int] = field(default_factory=dict)
    total_supply: int = 0

    @property
    def mempool_utilization(self) -> float:
        return self.mempool_size / self.mempool_capacity if self.mempool_capacity else 0.0

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> ChainMetrics:
        return cls(
            height=int(d["height"]),
            tip_hash=str(d["tip_hash"]),
            tip_timestamp_ms=int(d["tip_timestamp_ms"]),
            mempool_size=int(d["mempool_size"]),
            mempool_capacity=int(d["mempool_capacity"]),
            fee_floor=int(d["fee_floor"]),
            max_block_txs=int(d["max_block_txs"]),
            validators=tuple(d["validators"]),
            next_proposer=str(d["next_proposer"]),
            blocks_by_proposer={str(k): int(v) for k, v in d["blocks_by_proposer"].items()},
            total_supply=int(d["total_supply"]),
        )

    @classmethod
    def from_json(cls, text: str) -> ChainMetrics:
        return cls.from_dict(json.loads(text))
