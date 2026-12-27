"""End-to-end tests against the compiled Rust extension."""

from __future__ import annotations

import json

import pytest

_chain = pytest.importorskip("agentnet._chain")

from agentnet import ChainMetrics, Coordinator, Policy, RemoveValidator, SetFeeFloor  # noqa: E402
from agentnet.adapter import VotingAdapter  # noqa: E402
from agentnet.sim import run  # noqa: E402

SLOT = 1_000


def _setup(n=3):
    vals = [_chain.Keypair.insecure_from_label(f"v{i}") for i in range(n)]
    alice = _chain.Keypair.insecure_from_label("alice")
    bob = _chain.Keypair.insecure_from_label("bob").address
    chain = _chain.Chain([v.address for v in vals], {alice.address: 1000}, slot_ms=SLOT)
    return chain, {v.address: v for v in vals}, alice, bob


def _produce(chain, by, slot):
    return chain.produce_block(by[chain.slot_owner(slot)], slot * SLOT)


def test_transfer_round_trip():
    chain, by, alice, bob = _setup()
    chain.submit_transfer(alice, bob, 100, 5, 0)
    block = json.loads(_produce(chain, by, 1))
    assert block["header"]["height"] == 1 and block["header"]["slot"] == 1
    assert len(block["txs"]) == 1
    assert chain.balance(bob) == 100
    assert chain.nonce(alice.address) == 1
    m = ChainMetrics.from_json(chain.metrics_json())
    assert m.height == 1 and m.total_supply == 1000 and m.slot_ms == SLOT


def test_errors_surface_as_chain_error():
    chain, by, alice, bob = _setup()
    with pytest.raises(_chain.ChainError, match="below the floor"):
        chain.submit_transfer(alice, bob, 1, 0, 0)
    wrong = next(v for a, v in by.items() if a != chain.slot_owner(1))
    with pytest.raises(_chain.ChainError, match="proposed by"):
        chain.produce_block(wrong, SLOT)
    with pytest.raises(_chain.ChainError, match="invalid hex"):
        chain.balance("xyz")
    with pytest.raises(_chain.ChainError):
        chain.cast_vote(wrong, '{"kind": "explode"}', 5)


def test_peer_imports_blocks_and_rejects_tampering():
    a, by, alice, bob = _setup()
    b, *_ = _setup()
    a.submit_transfer(alice, bob, 7, 1, 0)
    for slot in range(1, 4):
        assert b.import_block(_produce(a, by, slot)) == "extended"
    assert b.height == 3 and b.balance(bob) == 7
    tampered = json.loads(_produce(a, by, 4))
    tampered["header"]["timestamp_ms"] += 1
    with pytest.raises(_chain.ChainError, match="signature"):
        b.import_block(json.dumps(tampered))


def test_fork_choice_reorgs_to_the_longer_branch():
    a, by, *_ = _setup()
    b, *_ = _setup()
    _produce(a, by, 1)
    b_blocks = [_produce(b, by, s) for s in (2, 3)]
    assert a.import_block(b_blocks[0]) == "side_chain"
    assert a.import_block(b_blocks[1]) == "reorg"
    assert a.block_json(2) == b.block_json(2)


def test_votes_from_a_majority_enact_on_chain():
    chain, by, *_ = _setup()
    keys = list(by.values())
    action = json.dumps({"kind": "set_fee_floor", "floor": 9})
    chain.cast_vote(keys[0], action, 10)
    _produce(chain, by, 1)
    m = ChainMetrics.from_json(chain.metrics_json())
    assert m.fee_floor == 1
    (p,) = m.pending_proposals
    assert p.action == SetFeeFloor(9) and p.votes_needed == 2 and len(p.voters) == 1
    chain.submit_vote(_chain.sign_vote(keys[1], action, 10))
    _produce(chain, by, 2)
    m = ChainMetrics.from_json(chain.metrics_json())
    assert m.fee_floor == 9
    (ev,) = m.governance_events
    assert ev.enacted and ev.action == SetFeeFloor(9) and ev.height == 2


def test_voting_adapter_casts_each_vote_once():
    chain, by, *_ = _setup()
    keys = list(by.values())
    adapter = VotingAdapter(chain, keys[0], ttl_blocks=5)

    class Always:
        name = "always"

        def observe(self, metrics, now_ms):
            return [SetFeeFloor(2)]

    c = Coordinator(adapter, [Always()], Policy())
    for _ in range(3):
        c.step(0)
    assert ChainMetrics.from_json(chain.metrics_json()).pending_votes == 1
    assert all(e.applied for e in c.audit)


def test_simulation_votes_out_the_offline_validator():
    chain, audits = run(ticks=40, n_validators=5, offline=2, offline_from_tick=10)
    offline = _chain.Keypair.insecure_from_label("validator-2").address
    m = ChainMetrics.from_json(chain.metrics_json())
    assert offline not in m.validators
    removals = [e for e in m.governance_events if e.action == RemoveValidator(offline)]
    assert len(removals) == 1 and removals[0].enacted
    assert len(removals[0].voters) >= 3
    # the offline operator cast no votes after going down
    assert all(e.now_ms < 10_000 for e in audits[offline])
    # every online operator voted for the removal itself
    for addr, audit in audits.items():
        if addr != offline:
            assert any(isinstance(e.action, RemoveValidator) and e.applied for e in audit), addr
    # the chain never stalled: only the offline validator's slots were skipped
    assert chain.height >= 30


def test_chain_refuses_a_removal_below_its_minimum_whatever_the_votes():
    chain, by, *_ = _setup(n=4)
    keys = list(by.values())
    target = keys[3].address
    action = json.dumps({"kind": "remove_validator", "address": target})
    for k in keys:
        chain.cast_vote(k, action, 10)
    _produce(chain, by, 1)
    m = ChainMetrics.from_json(chain.metrics_json())
    assert target in m.validators and m.min_validators == 4
    (ev,) = m.governance_events
    assert not ev.enacted and "below the minimum of 4" in (ev.error or "")


def test_only_a_simulation_build_holds_keys():
    # this suite runs on the insecure-sim build; a production build has no
    # Keypair at all (CI checks that build separately)
    assert _chain.SIMULATION_BUILD
    assert hasattr(_chain, "Keypair") and hasattr(_chain.Chain, "produce_block")
