"""End-to-end tests against the compiled Rust extension."""

from __future__ import annotations

import json

import pytest

_chain = pytest.importorskip("agentnet._chain")

from agentnet import ChainMetrics, RemoveValidator  # noqa: E402
from agentnet.sim import run  # noqa: E402


def _setup():
    vals = [_chain.Keypair.insecure_from_label(f"v{i}") for i in range(3)]
    alice = _chain.Keypair.insecure_from_label("alice")
    bob = _chain.Keypair.insecure_from_label("bob").address
    chain = _chain.Chain([v.address for v in vals], {alice.address: 1000})
    return chain, vals, alice, bob


def test_transfer_round_trip():
    chain, vals, alice, bob = _setup()
    chain.submit_transfer(alice, bob, 100, 5, 0)
    by = {v.address: v for v in vals}
    block = json.loads(chain.produce_block(by[chain.next_proposer], 1))
    assert block["header"]["height"] == 1 and len(block["txs"]) == 1
    assert chain.balance(bob) == 100
    assert chain.nonce(alice.address) == 1
    m = ChainMetrics.from_json(chain.metrics_json())
    assert m.height == 1 and m.total_supply == 1000


def test_errors_surface_as_chain_error():
    chain, vals, alice, bob = _setup()
    with pytest.raises(_chain.ChainError, match="below the floor"):
        chain.submit_transfer(alice, bob, 1, 0, 0)
    wrong = next(v for v in vals if v.address != chain.next_proposer)
    with pytest.raises(_chain.ChainError, match="proposed by"):
        chain.produce_block(wrong, 1)
    with pytest.raises(_chain.ChainError, match="invalid hex"):
        chain.balance("xyz")


def test_peer_can_import_produced_blocks():
    a, vals, alice, bob = _setup()
    b, *_ = _setup()
    a.submit_transfer(alice, bob, 7, 1, 0)
    by = {v.address: v for v in vals}
    for t in range(1, 4):
        b.import_block(a.produce_block(by[a.next_proposer], t))
    assert b.height == 3 and b.balance(bob) == 7
    tampered = json.loads(a.produce_block(by[a.next_proposer], 4))
    tampered["header"]["timestamp_ms"] = 5
    with pytest.raises(_chain.ChainError, match="signature"):
        b.import_block(json.dumps(tampered))


def test_simulation_recovers_from_offline_validator():
    chain, audit = run(ticks=40, n_validators=5, offline=2, offline_from_tick=10)
    removals = [e for e in audit if isinstance(e.action, RemoveValidator) and e.applied]
    assert len(removals) == 1
    offline_addr = _chain.Keypair.insecure_from_label("validator-2").address
    assert removals[0].action.address == offline_addr
    m = ChainMetrics.from_json(chain.metrics_json())
    assert offline_addr not in m.validators
    # the chain kept producing after the removal
    assert chain.height > 30
