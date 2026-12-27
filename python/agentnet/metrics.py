from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from agentnet.actions import Action, action_from_dict


@dataclass(frozen=True)
class PendingProposal:
    action: Action
    voters: tuple[str, ...]
    votes_needed: int


@dataclass(frozen=True)
class GovEvent:
    height: int
    action: Action
    voters: tuple[str, ...]
    enacted: bool
    error: str | None = None


@dataclass(frozen=True)
class ChainMetrics:
    """Snapshot of chain health, mirroring ``chain_core::ChainMetrics``."""

    height: int
    tip_hash: str
    tip_slot: int
    tip_timestamp_ms: int
    slot_ms: int
    mempool_size: int
    mempool_capacity: int
    fee_floor: int
    max_block_txs: int
    validators: tuple[str, ...]
    pending_votes: int = 0
    blocks_by_proposer: dict[str, int] = field(default_factory=dict)
    #: Slots each validator has missed since it last produced a block.
    missed_in_a_row: dict[str, int] = field(default_factory=dict)
    pending_proposals: tuple[PendingProposal, ...] = ()
    governance_events: tuple[GovEvent, ...] = ()
    total_supply: int = 0
    #: On-chain governance limits; every node enforces them when enacting.
    min_validators: int = 4
    removal_window_blocks: int = 0
    last_removal_height: int | None = None
    validator_allowlist: tuple[str, ...] = ()

    @property
    def mempool_utilization(self) -> float:
        return self.mempool_size / self.mempool_capacity if self.mempool_capacity else 0.0

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> ChainMetrics:
        return cls(
            height=int(d["height"]),
            tip_hash=str(d["tip_hash"]),
            tip_slot=int(d["tip_slot"]),
            tip_timestamp_ms=int(d["tip_timestamp_ms"]),
            slot_ms=int(d["slot_ms"]),
            mempool_size=int(d["mempool_size"]),
            mempool_capacity=int(d["mempool_capacity"]),
            fee_floor=int(d["fee_floor"]),
            max_block_txs=int(d["max_block_txs"]),
            validators=tuple(d["validators"]),
            pending_votes=int(d.get("pending_votes", 0)),
            blocks_by_proposer={str(k): int(v) for k, v in d["blocks_by_proposer"].items()},
            missed_in_a_row={str(k): int(v) for k, v in d.get("missed_in_a_row", {}).items()},
            pending_proposals=tuple(
                PendingProposal(
                    action_from_dict(p["action"]), tuple(p["voters"]), int(p["votes_needed"])
                )
                for p in d.get("pending_proposals", [])
            ),
            governance_events=tuple(
                GovEvent(
                    int(e["height"]),
                    action_from_dict(e["action"]),
                    tuple(e["voters"]),
                    bool(e["enacted"]),
                    e.get("error"),
                )
                for e in d.get("governance_events", [])
            ),
            total_supply=int(d["total_supply"]),
            min_validators=int(d.get("min_validators", 4)),
            removal_window_blocks=int(d.get("removal_window_blocks", 0)),
            last_removal_height=(
                None if d.get("last_removal_height") is None else int(d["last_removal_height"])
            ),
            validator_allowlist=tuple(str(a) for a in d.get("validator_allowlist", ())),
        )

    @classmethod
    def from_json(cls, text: str) -> ChainMetrics:
        return cls.from_dict(json.loads(text))
