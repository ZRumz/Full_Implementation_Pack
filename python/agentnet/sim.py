"""Local simulation: a few validators, random transfers, one validator that
goes offline, and the agents responding.

    python -m agentnet.sim --ticks 60 --offline 2
"""

from __future__ import annotations

import argparse
import logging
import random
from collections.abc import Sequence

from agentnet._chain import Chain, ChainError, Keypair
from agentnet.adapter import RustChainAdapter
from agentnet.agents import Agent, FeeAgent, LivenessAgent
from agentnet.coordinator import AuditEntry, Coordinator
from agentnet.policy import Policy, PolicyLimits

TICK_MS = 1_000


def run(
    ticks: int = 60,
    n_validators: int = 5,
    offline: int | None = 2,
    offline_from_tick: int = 10,
    tx_per_tick: int = 20,
    seed: int = 7,
    agents: Sequence[Agent] | None = None,
) -> tuple[Chain, list[AuditEntry]]:
    rng = random.Random(seed)
    vals = [Keypair.insecure_from_label(f"validator-{i}") for i in range(n_validators)]
    users = [Keypair.insecure_from_label(f"user-{i}") for i in range(8)]
    chain = Chain(
        [v.address for v in vals],
        {u.address: 1_000_000 for u in users},
        max_block_txs=15,
        mempool_size=200,
    )
    by_addr = {v.address: v for v in vals}
    nonces = {u.address: 0 for u in users}
    coordinator = Coordinator(
        RustChainAdapter(chain),
        agents if agents is not None else [LivenessAgent(stall_ms=3_000, strikes=2), FeeAgent()],
        Policy(PolicyLimits(min_validators=3)),
    )

    for tick in range(1, ticks + 1):
        now = tick * TICK_MS
        for _ in range(rng.randint(0, tx_per_tick)):
            u = rng.choice(users)
            to = rng.choice(users).address
            fee = rng.randint(1, 20)
            try:
                chain.submit_transfer(u, to, rng.randint(1, 100), fee, nonces[u.address])
                nonces[u.address] += 1
            except ChainError:
                pass  # below the fee floor or mempool full: the user gives up
        proposer = by_addr[chain.next_proposer]
        is_offline = offline is not None and tick >= offline_from_tick and proposer is vals[offline]
        if not is_offline:
            chain.produce_block(proposer, now)
        coordinator.step(now)
    return chain, coordinator.audit


def main(argv: Sequence[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--ticks", type=int, default=60)
    p.add_argument("--validators", type=int, default=5)
    p.add_argument("--offline", type=int, default=2, help="index of the validator that fails")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("-v", "--verbose", action="store_true")
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO if a.verbose else logging.WARNING)

    chain, audit = run(a.ticks, a.validators, a.offline, seed=a.seed)
    print(f"height {chain.height} after {a.ticks} ticks")
    for e in audit:
        mark = "applied" if e.applied else "rejected"
        reason = e.error or e.decision.reason
        print(f"  t={e.now_ms:>6} h={e.height:>3} {e.agent:<9} {mark:<8} {e.action} ({reason})")


if __name__ == "__main__":
    main()
