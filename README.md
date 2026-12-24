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
└──────────────────────────────────┬──────────────────────────────────┘
                                   │ wrapped by
┌──────────────────────────────────▼─────── Rust: chain-node ─────────┐
│  TCP peers · Hello / genesis check · tx + block gossip · GetBlocks  │
│  sync · validator slot loop · GetMetrics for monitoring clients     │
└─────────────────────────────────────────────────────────────────────┘
```

## Layout

The full architecture document is in [English](docs/ARCHITECTURE.en.md) and [Vietnamese](docs/ARCHITECTURE.md).


| Path | What it is |
| --- | --- |
| `crates/chain-core` | Ledger library: transactions, blocks, Merkle roots, accounts, mempool, validator schedule, block import rules. No I/O. |
| `crates/chain-node` | Peer-to-peer node library and the `agentnet-node` binary. |
| `crates/chain-py` | PyO3 bindings, built as `agentnet._chain`. |
| `python/agentnet` | Agents, the policy guard, the coordinator and a local simulator. |
| `python/agentnet/console` | Read-only operator console: reads the nodes, raises incidents, serves a page and a JSON read API. |
| `docker/`, `docker-compose.yml` | Images for the node and the console, and a local network of four nodes plus the console. |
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

### Running a local network

Three validators in a line (`v2 → v1 → v0`), so gossip has to be relayed:

```bash
cargo run -p chain-node -- --listen 127.0.0.1:7000 --key v0
```

```bash
cargo run -p chain-node -- --listen 127.0.0.1:7001 --key v1 --peer 127.0.0.1:7000
```

```bash
cargo run -p chain-node -- --listen 127.0.0.1:7002 --key v2 --peer 127.0.0.1:7001
```

Every node must be started with the same `--validators` (default
`v0,v1,v2`) and `--alloc` values, since they make up the genesis. Leave out
`--key` to run a node that follows the chain without producing blocks.

Read a node's metrics from Python, or run the agents against it in advisory
mode:

```python
import time

from agentnet import Coordinator, Policy
from agentnet.agents import FeeAgent, LivenessAgent
from agentnet.net import NodeClient, ObserverAdapter

client = NodeClient("127.0.0.1", 7000)
print(client.metrics())

coordinator = Coordinator(ObserverAdapter(client), [LivenessAgent(), FeeAgent()], Policy())
for entry in coordinator.step(now_ms=int(time.time() * 1000)):
    print(entry)
```

In advisory mode, approved actions are logged, not applied. A governance
change made on only one node would split the validator schedule.

### Networking

- **Wire format:** a 4-byte big-endian length, then a JSON message tagged
  by `type` (`hello`, `tx`, `block`, `get_blocks`, `blocks`,
  `get_metrics`, `metrics`, `get_node_info`, `node_info`). Frames over
  4 MiB close the connection.
- **Handshake:** both sides open with `hello`. A peer with a different
  protocol version or genesis hash is dropped. The genesis hash commits to
  the whole genesis configuration: validators, allocations and limits.
  Only the read-only requests `get_metrics`, `get_node_info` and
  `get_blocks` are answered before `hello`; anything else closes the
  connection.
- **Gossip:** new transactions and blocks are forwarded to every other
  peer once, using a bounded cache of recently seen ids.
- **Sync:** a node that hears of a height beyond its tip asks that peer for
  the gap with `get_blocks`. A validator that is behind its peers waits to
  sync before producing a block.
- **Validation:** blocks from peers go through `Chain::import_block`, the
  same checks a local block passes. Blocks stamped more than 5 s in the
  future are dropped.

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

### Docker network and operator console

Three validators, one following node and the operator console:

```bash
docker compose up --build -d
```

Then open <http://127.0.0.1:8080>. The console reads every node with the
read-only requests above, runs the agents in advisory mode, and shows height,
validators, blocks, incidents and agent proposals. It has no route that
writes to a node and holds no keys; it has no login either, so it is
published on 127.0.0.1 only.

Check which nodes the console can read, and why not:

```bash
docker compose run --rm --no-deps console --check
```

Stop a validator to watch the chain stall and the agents react:

```bash
docker compose stop node-2
```

```bash
docker compose start node-2
```

Run the console without Docker against local nodes:

```bash
python -m agentnet.console --nodes node-0=127.0.0.1:7000,node-1=127.0.0.1:7001,node-2=127.0.0.1:7002
```

To connect the console to nodes in Docker Desktop on your own machine
(publishing node ports, `host.docker.internal`, another console port), see
[docs/DOCKER_DESKTOP.md](docs/DOCKER_DESKTOP.md) (Vietnamese). See [section 12 of the architecture document](docs/ARCHITECTURE.en.md#12-operator-console-and-the-docker-network)
for what the console reads and what it leaves out.

## Scope and next steps

This is a development starting point, not a production network.
`insecure_from_label` keys are for tests and simulations only. Natural next
steps:

- **Network hardening:** authenticated, encrypted transport (for example
  Noise), peer scoring and banning, peer discovery, and detecting a
  proposer that signs two different blocks for one height.
- **Finality:** replace strict round-robin with a BFT protocol so one
  offline validator no longer halts the chain.
- **Persistence:** store blocks and state (for example RocksDB or sled).
- **Governance on-chain:** record approved agent actions as signed
  transactions so every node applies the same changes. This is what moves
  the agents from advisory mode to acting on a live network.
- **Agent evaluation:** run the simulator across seeds and fault scenarios
  to score agent and policy combinations.

## License

MIT OR Apache-2.0
