from __future__ import annotations

import dataclasses
import json

from conftest import VALS

from agentnet import RemoveValidator, SetFeeFloor
from agentnet.agents import FeeAgent, LivenessAgent, ModelAgent
from agentnet.agents.model import parse_actions


def test_liveness_flags_serial_absentee_with_cooldown(metrics):
    a = LivenessAgent(max_missed=3, cooldown_ms=10_000)
    assert a.observe(metrics, 0) == []
    absent = dataclasses.replace(metrics, missed_in_a_row={**metrics.missed_in_a_row, VALS[1]: 2})
    assert a.observe(absent, 0) == []
    absent = dataclasses.replace(metrics, missed_in_a_row={**metrics.missed_in_a_row, VALS[1]: 3})
    out = a.observe(absent, 1_000)
    assert out == [RemoveValidator(VALS[1], reason=out[0].reason)]
    assert "3 slots" in out[0].reason
    assert a.observe(absent, 5_000) == []  # cooling down
    assert len(a.observe(absent, 11_000)) == 1


def test_liveness_ignores_non_members(metrics):
    stranger = "ab" * 32
    m = dataclasses.replace(metrics, missed_in_a_row={stranger: 99})
    assert LivenessAgent().observe(m, 0) == []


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
