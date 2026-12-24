"""Local simulation: a few validators, random transfers, one validator that
goes offline, and the other validators' agents voting it out.

Each validator operator runs its own agents and policy and votes with its
own key. A change happens only when a majority of validators votes for it.

    python -m agentnet.sim --ticks 60 --offline 2
"""

from __future__ import annotations

import argparse
import logging
import random
from collections.abc import Callable, Sequence

from agentnet._chain import Chain, ChainError, Keypair
from agentnet.adapter import VotingAdapter
from agentnet.agents import Agent, FeeAgent, LivenessAgent
from agentnet.coordinator import AuditEntry, Coordinator
from agentnet.policy import Policy, PolicyLimits

TICK_MS = 1_000  # one slot per tick


def default_agents() -> list[Agent]:
    return [LivenessAgent(max_missed=3), FeeAgent()]


def run(
    ticks: int = 60,
    n_validators: int = 5,
    offline: int | None = 2,
    offline_from_tick: int = 10,
    tx_per_tick: int = 20,
    seed: int = 7,
    agents: Callable[[], Sequence[Agent]] = default_agents,
) -> tuple[Chain, dict[str, list[AuditEntry]]]:
    """Run the simulation. Returns the chain and each operator's audit log,
    keyed by validator address."""
    rng = random.Random(seed)
    vals = [Keypair.insecure_from_label(f"validator-{i}") for i in range(n_validators)]
    users = [Keypair.insecure_from_label(f"user-{i}") for i in range(8)]
    chain = Chain(
        [v.address for v in vals],
        {u.address: 1_000_000 for u in users},
        slot_ms=TICK_MS,
        max_block_txs=15,
        mempool_size=200,
    )
    by_addr = {v.address: v for v in vals}
    nonces = {u.address: 0 for u in users}
    operators = {
        v.address: Coordinator(
            VotingAdapter(chain, v), list(agents()), Policy(PolicyLimits(min_validators=3))
        )
        for v in vals
    }
    down = vals[offline].address if offline is not None else None

    for tick in range(1, ticks + 1):
        now = tick * TICK_MS
        for _ in range(rng.randint(0, tx_per_tick)):
            u = rng.choice(users)
            try:
                chain.submit_transfer(
                    u,
                    rng.choice(users).address,
                    rng.randint(1, 100),
                    rng.randint(1, 20),
                    nonces[u.address],
                )
                nonces[u.address] += 1
            except ChainError:
                pass  # below the fee floor or mempool full: the user gives up
        is_down = tick >= offline_from_tick
        owner = chain.slot_owner(tick)
        if not (is_down and owner == down):
            chain.produce_block(by_addr[owner], now)
        for addr, op in operators.items():
            if is_down and addr == down:
                continue  # its operator is offline too
            op.step(now)
    return chain, {addr: op.audit for addr, op in operators.items()}


def main(argv: Sequence[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--ticks", type=int, default=60)
    p.add_argument("--validators", type=int, default=5)
    p.add_argument("--offline", type=int, default=2, help="index of the validator that fails")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("-v", "--verbose", action="store_true")
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO if a.verbose else logging.WARNING)

    chain, audits = run(a.ticks, a.validators, a.offline, seed=a.seed)
    print(f"height {chain.height} after {a.ticks} slots")
    for addr, audit in audits.items():
        for e in audit:
            mark = "voted" if e.applied else "rejected"
            reason = e.error or e.decision.reason
            print(f"  op {addr[:8]} t={e.now_ms:>6} {e.agent:<9} {mark:<8} {e.action} ({reason})")
    from agentnet.metrics import ChainMetrics

    m = ChainMetrics.from_json(chain.metrics_json())
    print("governance events:")
    for ev in m.governance_events:
        status = "enacted" if ev.enacted else f"failed: {ev.error}"
        print(f"  h={ev.height:>3} {ev.action} {status} ({len(ev.voters)} votes)")


if __name__ == "__main__":
    main()
