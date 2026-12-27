from __future__ import annotations

from dataclasses import replace

from conftest import VALS

from agentnet import (
    AddValidator,
    AllowValidator,
    DisallowValidator,
    Policy,
    PolicyLimits,
    RemoveValidator,
    SetFeeFloor,
)


def test_fee_bounds_and_step(metrics):
    p = Policy(PolicyLimits(max_fee_floor=100, max_fee_step_factor=2.0))
    assert p.review(SetFeeFloor(8), metrics, 0).approved
    assert p.review(SetFeeFloor(2), metrics, 0).approved
    assert not p.review(SetFeeFloor(9), metrics, 0).approved  # x2.25
    assert not p.review(SetFeeFloor(1), metrics, 0).approved  # /4
    assert not p.review(SetFeeFloor(4), metrics, 0).approved  # no change
    assert not p.review(SetFeeFloor(0), metrics, 0).approved
    assert not p.review(SetFeeFloor(101), metrics, 0).approved


def test_removal_floor_and_rate_limit(metrics):
    p = Policy(PolicyLimits(min_validators=3, max_removals_per_window=1, removal_window_ms=1000))
    a = RemoveValidator(VALS[0])
    assert p.review(a, metrics, 0).approved
    p.record_applied(a, 0)
    assert not p.review(RemoveValidator(VALS[1]), metrics, 500).approved
    assert p.review(RemoveValidator(VALS[1]), metrics, 1500).approved
    assert not p.review(RemoveValidator("ff" * 32), metrics, 5000).approved


def test_removal_keeps_min_set(metrics):
    p = Policy(PolicyLimits(min_validators=5))
    assert not p.review(RemoveValidator(VALS[0]), metrics, 0).approved


def test_add_requires_allowlist(metrics):
    new = "ab" * 32
    on_chain = replace(metrics, validator_allowlist=(new,))
    assert not Policy().review(AddValidator(new), on_chain, 0).approved
    p = Policy(PolicyLimits(validator_allowlist=frozenset({new})))
    assert p.review(AddValidator(new), on_chain, 0).approved
    assert not p.review(AddValidator(VALS[0]), on_chain, 0).approved
    # the chain would refuse it too, so the policy refuses it early
    d = p.review(AddValidator(new), metrics, 0)
    assert not d.approved and "on-chain" in d.reason


def test_chain_limits_apply_even_with_a_looser_policy(metrics):
    loose = Policy(PolicyLimits(min_validators=1))
    four = replace(metrics, validators=VALS[:4])
    d = loose.review(RemoveValidator(VALS[0]), four, 0)
    assert not d.approved and "below 4" in d.reason
    windowed = replace(metrics, last_removal_height=9, removal_window_blocks=100)
    d = loose.review(RemoveValidator(VALS[0]), windowed, 0)
    assert not d.approved and "removal window" in d.reason


def test_agents_cannot_change_the_allowlist(metrics):
    for action in (AllowValidator("ab" * 32), DisallowValidator("ab" * 32)):
        d = Policy().review(action, metrics, 0)
        assert not d.approved and "human operator" in d.reason


def test_unknown_action_rejected(metrics):
    assert not Policy().review("drop_table", metrics, 0).approved  # type: ignore[arg-type]
