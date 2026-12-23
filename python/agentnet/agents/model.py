from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import asdict, dataclass

from agentnet.actions import Action, AddValidator, RemoveValidator, SetFeeFloor
from agentnet.metrics import ChainMetrics

log = logging.getLogger(__name__)

Complete = Callable[[str], str]
"""Any text-in, text-out model call: an LLM SDK, a local model, a stub."""

PROMPT = """You manage a proof-of-authority blockchain. Current metrics (JSON):
{metrics}

The time is {now_ms} ms. Propose zero or more actions as a JSON list. Allowed:
  {{"kind": "set_fee_floor", "floor": <int>, "reason": "..."}}
  {{"kind": "remove_validator", "address": "<hex>", "reason": "..."}}
  {{"kind": "add_validator", "address": "<hex>", "reason": "..."}}
A deterministic policy reviews every action and rejects anything outside
its limits. Reply with the JSON list only."""


@dataclass
class ModelAgent:
    """Asks a language model for proposals.

    The model's reply is parsed strictly: anything that is not a well-formed
    action is dropped, and whatever survives still goes through the policy.
    The metrics are the only input, so nothing outside the chain's own state
    reaches the prompt.
    """

    complete: Complete
    name: str = "model"
    max_actions: int = 3

    def observe(self, metrics: ChainMetrics, now_ms: int) -> list[Action]:
        prompt = PROMPT.format(metrics=json.dumps(asdict(metrics)), now_ms=now_ms)
        return parse_actions(self.complete(prompt))[: self.max_actions]


def parse_actions(text: str) -> list[Action]:
    try:
        raw = json.loads(text)
    except json.JSONDecodeError:
        log.warning("model reply is not JSON; ignoring")
        return []
    if not isinstance(raw, list):
        return []
    out: list[Action] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        reason = str(item.get("reason", ""))[:500]
        kind = item.get("kind")
        try:
            if kind == "set_fee_floor" and type(item["floor"]) is int:
                out.append(SetFeeFloor(item["floor"], reason))
            elif kind == "remove_validator":
                out.append(RemoveValidator(_hex_address(item["address"]), reason))
            elif kind == "add_validator":
                out.append(AddValidator(_hex_address(item["address"]), reason))
        except (KeyError, ValueError):
            continue
    return out


def _hex_address(v: object) -> str:
    if not isinstance(v, str) or len(v) != 64:
        raise ValueError("address must be 64 hex characters")
    bytes.fromhex(v)
    return v.lower()
