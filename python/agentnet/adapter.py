from __future__ import annotations

import json
from typing import Protocol

from agentnet.actions import Action, action_to_dict
from agentnet.metrics import ChainMetrics


class ChainAdapter(Protocol):
    """What the coordinator needs from a chain: read metrics, apply actions."""

    def metrics(self) -> ChainMetrics: ...

    def apply(self, action: Action) -> None: ...


class VoteCaster:
    """Applies an approved action by casting this validator's governance
    vote for it. The change happens on chain only once a majority of
    validators has voted for the same action.

    A live vote is not cast again: the adapter remembers what it voted for
    and until which block, so an agent that proposes the same thing every
    step does not flood the vote pool.
    """

    def __init__(self, ttl_blocks: int = 20) -> None:
        if ttl_blocks < 1:
            raise ValueError("ttl_blocks must be at least 1")
        self.ttl_blocks = ttl_blocks
        self._voted: dict[str, int] = {}

    def apply(self, action: Action) -> None:
        action_json = json.dumps(action_to_dict(action), sort_keys=True)
        height = self._height()
        if self._voted.get(action_json, -1) > height:
            return
        expires_at = height + self.ttl_blocks
        self._submit(action_json, expires_at)
        self._voted = {k: v for k, v in self._voted.items() if v > height}
        self._voted[action_json] = expires_at

    def _height(self) -> int:
        raise NotImplementedError

    def _submit(self, action_json: str, expires_at: int) -> None:
        raise NotImplementedError


class VotingAdapter(VoteCaster):
    """Votes on the in-process Rust ledger (``agentnet._chain.Chain``) with
    one validator's key held in Python. Simulation builds only (the
    ``insecure-sim`` feature): used by the simulator and tests. On a live
    network use :class:`agentnet.net.NodeProposalAdapter`."""

    def __init__(self, chain: object, voter: object, ttl_blocks: int = 20) -> None:
        super().__init__(ttl_blocks)
        self.chain = chain
        self.voter = voter

    def metrics(self) -> ChainMetrics:
        return ChainMetrics.from_json(self.chain.metrics_json())  # type: ignore[attr-defined]

    def _height(self) -> int:
        return int(self.chain.height)  # type: ignore[attr-defined]

    def _submit(self, action_json: str, expires_at: int) -> None:
        self.chain.cast_vote(self.voter, action_json, expires_at)  # type: ignore[attr-defined]
