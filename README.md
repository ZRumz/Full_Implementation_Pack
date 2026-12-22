# Full_Implementation_Pack

A starter project for a blockchain network that AI agents help manage. The
ledger is written in Rust; the management agents are written in Python and
call into the ledger through a PyO3 extension.

```
┌───────────────────────── Python: agentnet ─────────────────────────┐
│  Agents (Liveness, Fee, Model)  ──propose──▶  Policy  ──approve──▶  │
│                                               (hard limits)         │
│                                  Coordinator ──apply──▶ ChainAdapter│
│                                      │ audit log                    │
└──────────────────────────────────────┼──────────────────────────────┘
                                       ▼ PyO3 (agentnet._chain)
┌───────────────────────── Rust: chain-core ─────────────────────────┐
│  Chain: blocks · Ledger (balances, nonces) · Mempool (fee floor)   │
│  ValidatorSet (round-robin proof of authority) · ed25519 · SHA-256 │
└─────────────────────────────────────────────────────────────────────┘
```

## Layout

| Path | What it is |
| --- | --- |
| `crates/chain-core` | Ledger library: transactions, blocks, Merkle roots, accounts, mempool, validator schedule, block import rules. No I/O. |
| `crates/chain-py` | PyO3 bindings, built as `agentnet._chain`. |
| `python/agentnet` | Agents, the policy guard, the coordinator and a local simulator. |
| `tests/python` | Unit tests for the Python side and end-to-end tests through the extension. |

## How control flows

1. **Agents observe** a `ChainMetrics` snapshot (height, tip age, mempool
   load, validators, next proposer) and return proposed `Action`s. They
   never touch the chain.
   - `LivenessAgent`: a validator that keeps missing its slot stalls a
     round-robin chain, so after N strikes it proposes removing it.
   - `FeeAgent`: raises the mempool fee floor under congestion and eases it
     back afterwards.
   - `ModelAgent`: sends the metrics to any `str -> str` model call (an LLM
     SDK, a local model) and parses its reply strictly into actions.
2. **The policy reviews** each proposal against deterministic limits: fee
   bounds and maximum step size, a minimum validator count, a removal rate
   limit, and an allowlist for new validators. Unknown action kinds are
   rejected.
3. **The coordinator applies** only approved actions and records every
   proposal, decision and outcome in an audit log.

Keeping the limits in plain code, outside any model, means a wrong or
manipulated agent can at most propose something the policy turns down.

## Getting started

You need Rust (stable) and Python 3.10 or newer.

```bash
python -m venv .venv && . .venv/bin/activate
```

```bash
pip install -e ".[dev]"
```

```bash
cargo test --workspace && pytest
```

Run the simulation. One of five validators goes offline at tick 10; the
liveness agent detects the stall and the policy approves removing it:

```bash
python -m agentnet.sim --ticks 40 -v
```

### Using the ledger from Python

```python
from agentnet._chain import Chain, Keypair

vals = [Keypair.insecure_from_label(f"v{i}") for i in range(3)]
alice = Keypair.insecure_from_label("alice")
chain = Chain([v.address for v in vals], {alice.address: 1_000})

chain.submit_transfer(alice, vals[0].address, amount=10, fee=1, nonce=0)
proposer = next(v for v in vals if v.address == chain.next_proposer)
block_json = chain.produce_block(proposer, timestamp_ms=1_000)
```

### Wiring in a language model

`ModelAgent` takes any function from prompt text to reply text, so the
model provider is your choice:

```python
from agentnet.agents import ModelAgent

agent = ModelAgent(complete=lambda prompt: my_llm_client(prompt))
```

## Scope and next steps

This is a single-process starting point, not a production network.
`insecure_from_label` keys are for tests and simulations only. Natural next
steps:

- **Networking:** a p2p layer (for example `libp2p`) that gossips
  transactions and blocks, using `Chain::import_block` for validation.
- **Finality:** replace strict round-robin with a BFT protocol so one
  offline validator no longer halts the chain.
- **Persistence:** store blocks and state (for example RocksDB or sled).
- **Governance on-chain:** record approved agent actions as signed
  transactions so every node applies the same changes.
- **Agent evaluation:** run the simulator across seeds and fault scenarios
  to score agent and policy combinations.

## License

MIT OR Apache-2.0
