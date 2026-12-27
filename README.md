# Full_Implementation_Pack

A starter project for a blockchain network that AI agents help manage. The
ledger and the peer-to-peer node are written in Rust; the management agents
are written in Python and reach the ledger through a PyO3 extension or over
the node's wire protocol.

```
┌──────────────────────── Python: agentnet (per validator) ──────────────────┐
│  Agents (Liveness, Fee, Model) ──propose──▶ Policy ──approve──▶ Coordinator │
│                                             (hard limits)    │ audit log    │
│                                                              ▼              │
│                                   NodeProposalAdapter (holds no key)        │
│                                   sends the unsigned action + agent token   │
└──────────────────────────────────────────────┬──────────────────────────────┘
                                               ▼ propose_action
┌──────────────── Rust: chain-node (the validator's own node) ────────────────┐
│  token check · on-chain limits · human approvals for validator changes     │
│  audit log · signs the vote with the key only the node holds               │
└──────────────────────────────────────────────┬──────────────────────────────┘
                                               ▼ vote
┌─────────────────────────────── Rust: chain-core ────────────────────────────┐
│  Block tree + fork choice · slot-based proof of authority · Ledger          │
│  Mempool (txs + votes) · Governance: majority of validators ⇒ enacted       │
└──────────────────────────────────────────────┬──────────────────────────────┘
                                               │ wrapped by
┌──────────────────────────────────────────────▼──────── Rust: chain-node ────┐
│  TCP peers · genesis check · tx / vote / block gossip · fork-aware sync     │
│  slot producer · client API: get_metrics, submit_tx, submit_vote            │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Layout

The full architecture document is in [English](docs/ARCHITECTURE.en.md) and [Vietnamese](docs/ARCHITECTURE.md).

| Path | What it is |
| --- | --- |
| `crates/chain-core` | Ledger library: transactions, blocks, Merkle roots, accounts, mempool, slot schedule, fork choice, governance. No I/O. |
| `crates/chain-node` | Peer-to-peer node library and the `agentnet-node` binary. |
| `crates/chain-py` | PyO3 bindings, built as `agentnet._chain`. |
| `python/agentnet` | Agents, the policy guard, the coordinator, adapters, a node client and a local simulator. |
| `python/agentnet/console` | Read-only operator console: reads the nodes, raises incidents, serves a page and a JSON read API. |
| `docker/`, `docker-compose.yml` | Images for the node and the console, and a local network of four nodes plus the console. |
| `tests/python` | Unit tests for the Python side and end-to-end tests through the extension and against live nodes. |

## How control flows

1. **Agents observe** a `ChainMetrics` snapshot and return proposed
   `Action`s. They never touch the chain.
   - `LivenessAgent`: proposes removing a validator that has missed its
     last N slots in a row.
   - `FeeAgent`: raises the fee floor under congestion and eases it back
     afterwards.
   - `ModelAgent`: sends the metrics to any `str -> str` model call (an LLM
     SDK, a local model) and parses its reply strictly into actions.
2. **The policy reviews** each proposal against deterministic limits: fee
   bounds and maximum step size, a minimum validator count, a removal rate
   limit, and an allowlist for new validators. Unknown action kinds are
   rejected.
3. **The node signs.** The coordinator sends an approved action to its
   validator's node as an unsigned proposal. The node checks the agent
   token and the on-chain limits; adding or removing a validator also needs
   a human approver's signature. Only then does the node sign the vote with
   its own key, which Python never sees. Both the coordinator and the node
   keep an audit log.
4. **The chain decides.** Votes travel inside blocks. Once a strict
   majority of the current validators has a live vote for the same action,
   it is enacted while that block is applied, so every node makes the same
   change at the same height.

So a change needs agreement from a majority of validator operators, each
running their own agents and policy. A wrong or manipulated agent can at
most get one vote cast, only for something its node's checks allow, and
never for a change to the validator set without a human approval. The
chain itself refuses removals below the minimum set, more than one removal
per window, and additions outside the on-chain allowlist.

## Consensus in brief

- **Slots:** time is cut into slots of `slot_ms`; slot `s` belongs to
  validator `s % n`. A block names its slot, and its slot must come after
  its parent's. An offline validator's slots are skipped and the chain
  keeps going.
- **Fork choice:** each node keeps a tree of valid blocks. The branch with
  the most blocks wins; ties go to the earlier slot, then the lower hash.
  Switching branches (a reorg) puts the dropped blocks' transactions and
  votes back in the pool.
- **Liveness data:** the chain counts, per validator, the slots missed in a
  row since its last block. That is what `LivenessAgent` reads.

## Getting started

You need Rust (stable) and Python 3.10 or newer.

```bash
python -m venv .venv && . .venv/bin/activate
```

```bash
MATURIN_PEP517_ARGS="--features insecure-sim" pip install -e ".[dev]"
```

The `insecure-sim` feature adds the simulation helpers (keys in Python,
signing votes, producing blocks) that the tests and `agentnet.sim` use. A
production install leaves it out: `pip install .`.

```bash
cargo test --workspace && pytest
```

Run the simulation. Five validators each run their own agents; one goes
offline at slot 10, the chain skips its slots, and the other four vote it
out:

```bash
python -m agentnet.sim --ticks 40 -v
```

### Running a local network

Make a secret key for each validator. `keygen` writes `keys/v0.key` and so
on with mode `0600`, never replaces an existing file, and lists the public
keys in `keys/validators.txt`:

```bash
cargo run -p chain-node -- keygen --out keys --validators-file validators.txt v0 v1 v2
```

Three validators in a line (`v2 → v1 → v0`), so gossip has to be relayed:

```bash
cargo run -p chain-node -- --listen 127.0.0.1:7000 --validators-file keys/validators.txt --key-file keys/v0.key
```

```bash
cargo run -p chain-node -- --listen 127.0.0.1:7001 --validators-file keys/validators.txt --key-file keys/v1.key --peer 127.0.0.1:7000
```

```bash
cargo run -p chain-node -- --listen 127.0.0.1:7002 --validators-file keys/validators.txt --key-file keys/v2.key --peer 127.0.0.1:7001
```

Every node must be started with the same validators file, `--alloc`
(`ADDRESS=AMOUNT`) and `--slot-ms` values, since they make up the genesis.
Leave out `--key-file` to run a node that follows the chain without
producing blocks. A node refuses a key file that group or others can read,
and a key that is not in the validators file.

Run one validator's agents against its node. Start the node with
`--agent-token-file keys/agent.token` (a secret of at least 16 characters,
mode `0600`); approved actions become proposals that the node checks and
signs:

```python
import time

from agentnet import Coordinator, Policy
from agentnet.agents import FeeAgent, LivenessAgent
from agentnet.net import NodeClient, NodeProposalAdapter

client = NodeClient("127.0.0.1", 7000)
token = open("keys/agent.token").read().strip()  # the agent token, not a key
coordinator = Coordinator(
    NodeProposalAdapter(client, token), [LivenessAgent(), FeeAgent()], Policy()
)
for entry in coordinator.step(now_ms=int(time.time() * 1000)):
    print(entry)
print(client.metrics().pending_proposals)
```

Adding or removing a validator needs human approval: start the nodes with
`--approvers-file` (approvers' public keys, made with `keygen`), and have an
approver sign the action with `agentnet-node approve --key-file ... --genesis
... --action '{"kind":"remove_validator","address":"..."}' --expires-at ...`.
The agent sends that approval with its proposal
(`NodeClient.propose(..., approvals=[...])`).

A node that is not a validator can use `ObserverAdapter` instead: the agents
and policy run, and approved actions are only logged.

### Networking

- **Wire format:** a 4-byte big-endian length, then a JSON message tagged
  by `type`. Frames over 4 MiB close the connection.
- **Handshake:** both sides open with `hello`. A peer with a different
  protocol version or genesis hash is dropped. The genesis hash commits to
  the whole genesis configuration.
- **Clients:** before `hello`, a connection may send the read-only requests
  `get_metrics`, `get_node_info` and `get_blocks`, the submissions
  `submit_tx` and `submit_vote`, and the agent request `propose_action`
  (answered with `submitted` or `rejected`). Anything else closes it.
- **Gossip:** transactions, votes and blocks are forwarded to every other
  peer once, using a bounded cache of recently seen ids. Side-chain blocks
  are forwarded too, so every node can apply fork choice.
- **Sync:** a block with an unknown parent makes the node ask that peer for
  its recent blocks, reaching further back until the branches meet.
- **Storage:** with `--data-dir`, a node keeps its canonical blocks on disk
  and replays them on start, so a restart resumes where it stopped.
- **Validation:** blocks from peers go through `Chain::import_block`, the
  same checks a local block passes. Blocks stamped more than 5 s in the
  future are dropped.

### Using the ledger from Python

```python
import json

# simulation build only (the insecure-sim feature)
from agentnet._chain import Chain, Keypair

vals = [Keypair.from_seed(bytes([i + 1]) * 32) for i in range(3)]
by_addr = {v.address: v for v in vals}
alice = Keypair.from_seed(bytes([9]) * 32)
chain = Chain([v.address for v in vals], {alice.address: 1_000}, slot_ms=1_000)

chain.submit_transfer(alice, vals[0].address, amount=10, fee=1, nonce=0)
chain.cast_vote(vals[0], json.dumps({"kind": "set_fee_floor", "floor": 5}), 20)
chain.cast_vote(vals[1], json.dumps({"kind": "set_fee_floor", "floor": 5}), 20)
slot = 1
block_json = chain.produce_block(by_addr[chain.slot_owner(slot)], timestamp_ms=slot * 1_000)
```

### Wiring in a language model

`ModelAgent` takes any function from prompt text to reply text, so the
model provider is your choice:

```python
from agentnet.agents import ModelAgent

agent = ModelAgent(complete=lambda prompt: my_llm_client(prompt))
```

### Docker network and operator console

Three validators, one following node and the operator console. Make the
validator keys once after the first build; each key is mounted as a Docker
secret into its own node only:

```bash
docker compose build
```

```bash
scripts/dev-keys.sh
```

```bash
docker compose up -d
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

Stop a validator: the others keep producing in their own slots, and the
console reports node-2 unreachable and its missed slots:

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

This is a development starting point, not a production network. Keys
derived from labels exist only in tests and in the `insecure-sim` Python
build; the node binary has no way to make one. Natural next steps:

- **Finality:** longest-chain fork choice gives no point after which a
  block can never be reverted. A BFT protocol would add finality.
- **Network hardening:** authenticated, encrypted transport (for example
  Noise), peer scoring and banning, peer discovery, and detecting a
  proposer that signs two blocks for one slot.
- **Persistence and pruning:** store blocks and state (for example RocksDB
  or sled), and prune the per-block state the block tree keeps in memory.
- **Agent evaluation:** run the simulator across seeds and fault scenarios
  to score agent and policy combinations.

## License

MIT OR Apache-2.0
