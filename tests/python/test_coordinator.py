from __future__ import annotations

import dataclasses

from conftest import VALS

from agentnet import Coordinator, Policy, PolicyLimits, RemoveValidator, SetFeeFloor
from agentnet.metrics import ChainMetrics


class FakeChain:
    def __init__(self, m: ChainMetrics) -> None:
        self.m = m
        self.applied: list[object] = []

    def metrics(self) -> ChainMetrics:
        return self.m

    def apply(self, action: object) -> None:
        self.applied.append(action)
        if isinstance(action, SetFeeFloor):
            self.m = dataclasses.replace(self.m, fee_floor=action.floor)
        if isinstance(action, RemoveValidator):
            vals = tuple(v for v in self.m.validators if v != action.address)
            self.m = dataclasses.replace(self.m, validators=vals)


class Scripted:
    def __init__(self, name, actions):
        self.name, self.actions = name, actions

    def observe(self, metrics, now_ms):
        return list(self.actions)


class Broken:
    name = "broken"

    def observe(self, metrics, now_ms):
        raise RuntimeError("boom")


def test_only_approved_actions_are_applied(metrics):
    # the chain's own minimum is 3 here, so the second removal meets the rate limit
    chain = FakeChain(dataclasses.replace(metrics, min_validators=3))
    agents = [
        Broken(),
        Scripted("a", [SetFeeFloor(8), SetFeeFloor(1000)]),
        Scripted("b", [RemoveValidator(VALS[0]), RemoveValidator(VALS[1])]),
    ]
    c = Coordinator(chain, agents, Policy(PolicyLimits(min_validators=3)))
    entries = c.step(1_000)
    assert chain.applied == [SetFeeFloor(8), RemoveValidator(VALS[0])]
    assert [e.applied for e in entries] == [True, False, True, False]
    assert entries[3].decision.reason == "removal rate limit reached"
    assert len(c.audit) == 4
