from __future__ import annotations

import dataclasses
import json

from conftest import VALS

from agentnet import RemoveValidator, SetFeeFloor
from agentnet.agents import FeeAgent, LivenessAgent, ModelAgent
from agentnet.agents.model import parse_actions


def test_liveness_needs_consecutive_strikes(metrics):
    a = LivenessAgent(stall_ms=5_000, strikes=2)
    assert a.observe(metrics, 12_000) == []  # not stalled yet
    assert a.observe(metrics, 16_000) == []  # strike 1
    out = a.observe(metrics, 17_000)  # strike 2
    assert out == [RemoveValidator(VALS[1], reason=out[0].reason)]
    # recovery resets the count
    assert a.observe(dataclasses.replace(metrics, tip_timestamp_ms=17_000), 18_000) == []
    assert a.observe(metrics, 30_000) == []


def test_fee_agent(metrics):
    a = FeeAgent()
    assert a.observe(dataclasses.replace(metrics, mempool_size=90), 0)[0].floor == 6
    assert a.observe(dataclasses.replace(metrics, mempool_size=5), 0)[0].floor == 2
    assert a.observe(dataclasses.replace(metrics, mempool_size=50), 0) == []


def test_parse_actions_is_strict():
    good = "ab" * 32
    text = json.dumps(
        [
            {"kind": "set_fee_floor", "floor": 3, "reason": "x"},
            {"kind": "set_fee_floor", "floor": "3"},
            {"kind": "set_fee_floor", "floor": True},
            {"kind": "remove_validator", "address": good.upper()},
            {"kind": "remove_validator", "address": "nothex"},
            {"kind": "shutdown"},
            "junk",
        ]
    )
    assert parse_actions(text) == [SetFeeFloor(3, "x"), RemoveValidator(good)]
    assert parse_actions("not json") == []
    assert parse_actions('{"kind": "set_fee_floor"}') == []


def test_model_agent_uses_callable(metrics):
    seen = {}

    def fake(prompt: str) -> str:
        seen["prompt"] = prompt
        return json.dumps([{"kind": "set_fee_floor", "floor": 5}] * 10)

    out = ModelAgent(fake, max_actions=2).observe(metrics, 1)
    assert out == [SetFeeFloor(5), SetFeeFloor(5)]
    assert VALS[1] in seen["prompt"]
