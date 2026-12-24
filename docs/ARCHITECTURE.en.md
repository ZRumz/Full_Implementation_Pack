# agentnet system architecture

*[Tiếng Việt](ARCHITECTURE.md) · English*

This document describes the whole architecture of Full_Implementation_Pack: a
blockchain ledger written in Rust, a peer-to-peer (p2p) network between nodes,
and a Python layer of AI agents that help manage the network. Every number
and name here matches the source on this branch; when the code changes,
update this document in the same change.

## Contents

1. [Goals and scope](#1-goals-and-scope)
2. [Component overview](#2-component-overview)
3. [Ledger core: `chain-core`](#3-ledger-core-chain-core)
4. [Peer-to-peer network: `chain-node`](#4-peer-to-peer-network-chain-node)
5. [Python bridge: `chain-py`](#5-python-bridge-chain-py)
6. [Agent layer: `agentnet`](#6-agent-layer-agentnet)
7. [Main flows](#7-main-flows)
8. [Trust and safety model](#8-trust-and-safety-model)
9. [Configuration and defaults](#9-configuration-and-defaults)
10. [Testing and CI](#10-testing-and-ci)
11. [Current limits and roadmap](#11-current-limits-and-roadmap)
12. [Operator console and the Docker network](#12-operator-console-and-the-docker-network)

---

## 1. Goals and scope

**Goals**

- A small, readable ledger that is real enough for research: signed
  transactions, blocks, account state, proof-of-authority (PoA) consensus.
- A p2p network so that several nodes hold one chain together.
- An AI agent layer that watches network health and **proposes** changes
  (fee floor, validator set), where every proposal must pass a fixed set of
  rules before it is applied.

**Design principles**

| Principle | Where it shows in the code |
| --- | --- |
| The core has no I/O | `chain-core` opens no sockets, reads no clock and writes no disk. Time is passed in from outside. |
| Trust no peer | Blocks from the network go through the same `Chain::import_block`, with the same checks as locally produced blocks. |
| Agents only propose | Agents return `Action`s; only the `Coordinator` applies them, and only after the `Policy` approves. |
| The rules are plain code | `Policy` contains no model, so a wrong or manipulated agent cannot get past its limits. |
| State changes are all or nothing | A block is applied to a copy of the ledger; the copy replaces the original only if every transaction is valid. |

**Out of scope (for now):** persistent storage, Byzantine fault-tolerant
(BFT) consensus, encrypted transport, on-chain governance. See
[section 11](#11-current-limits-and-roadmap).

---

## 2. Component overview

```mermaid
flowchart TB
    subgraph PY["Python: agentnet"]
        AG["Agents<br/>LivenessAgent · FeeAgent · ModelAgent"]
        POL["Policy<br/>(hard limits)"]
        CO["Coordinator<br/>+ audit log"]
        AD1["RustChainAdapter<br/>(in process)"]
        AD2["ObserverAdapter + NodeClient<br/>(live network, advisory mode)"]
        SIM["sim.py<br/>(local simulation)"]
        AG -- "propose Action" --> CO
        CO -- "review()" --> POL
        CO -- "apply()" --> AD1
        CO -- "metrics()" --> AD2
        SIM --> CO
    end

    subgraph RS["Rust"]
        CPY["chain-py<br/>(PyO3: agentnet._chain)"]
        CORE["chain-core<br/>Chain · Ledger · Mempool · ValidatorSet"]
        NODE["chain-node<br/>Node · protocol · agentnet-node binary"]
        CPY --> CORE
        NODE --> CORE
    end

    AD1 --> CPY
    AD2 -- "TCP: get_metrics" --> NODE
    NODE <-- "TCP: hello · tx · block · get_blocks" --> PEERS["Other nodes"]
```

| Path | Language | Role |
| --- | --- | --- |
| `crates/chain-core` | Rust | Data types, cryptography, validity rules, state, mempool, validator schedule. |
| `crates/chain-node` | Rust (tokio) | P2p node: TCP connections, gossip, block sync, block production loop; the `agentnet-node` binary. |
| `crates/chain-py` | Rust (PyO3) | Exposes `chain-core` to Python as `agentnet._chain`. |
| `python/agentnet` | Python | Agents, `Policy`, `Coordinator`, adapters, network client, simulation. |
| `tests/python` | Python | Unit and end-to-end tests (through the extension and against a real node). |
| `.github/workflows/ci.yml` | YAML | CI for both Rust and Python. |

---

## 3. Ledger core: `chain-core`

### 3.1 Modules

| Module | Contents |
| --- | --- |
| `crypto` | `Hash` (SHA-256), `Address` (32-byte ed25519 public key), `Keypair`. Hashes and addresses serialize as hex strings. |
| `tx` | `Transaction`: a signed value transfer. |
| `block` | `BlockHeader`, `Block`, `merkle_root`. |
| `state` | `Ledger`: balance and nonce of each account. |
| `mempool` | `Mempool`: pending transactions, with a size limit and a fee floor. |
| `consensus` | `ValidatorSet`: the round-robin block proposer schedule. |
| `chain` | `Chain`, `GenesisConfig`, `ChainMetrics`: puts everything together. |
| `error` | `ChainError`: every domain error, each with a clear name. |

### 3.2 Data model

```mermaid
classDiagram
    class Transaction {
        from: Address
        to: Address
        amount: u64
        fee: u64
        nonce: u64
        signature: Bytes64
        id() Hash
    }
    class BlockHeader {
        height: u64
        parent: Hash
        timestamp_ms: u64
        tx_root: Hash
        proposer: Address
        hash() Hash
    }
    class Block {
        header: BlockHeader
        txs: Vec~Transaction~
        signature: Bytes64
    }
    class Account {
        balance: u64
        nonce: u64
    }
    class Chain {
        blocks: Vec~Block~
        ledger: Ledger
        validators: ValidatorSet
        mempool: Mempool
    }
    Block *-- BlockHeader
    Block *-- Transaction
    Chain *-- Block
    Chain --> Account : Ledger
```

### 3.3 Signatures and hashing

- **Signed bytes** have a fixed layout (not JSON) and start with a domain
  tag, so a signature for one kind of object is never valid for another:
  - Transaction: `"agentnet/tx/v1" ‖ from ‖ to ‖ amount ‖ fee ‖ nonce` (big-endian integers).
  - Block header: `"agentnet/block/v1" ‖ height ‖ parent ‖ timestamp_ms ‖ tx_root ‖ proposer`.
- **Transaction id** `tx.id()` = SHA-256 of the signed bytes followed by the signature.
- **Block hash** = SHA-256 of the header's signed bytes.
- **Verification** uses ed25519 `verify_strict` to reject malformed signatures.
- **Merkle root** over transaction ids: leaves carry prefix `0x00`, inner
  nodes `0x01` (so a leaf cannot pose as an inner node); an odd node is
  paired with itself; an empty list gives `Hash::ZERO`.

### 3.4 Genesis block

Block 0 has no signature. Its `parent` field points to no block; instead it
holds the **genesis configuration commitment**: SHA-256 of
`"agentnet/genesis/v1"` followed by the canonical JSON of `GenesisConfig`
(allocations sorted first). So two nodes share a genesis hash if and only if
they start from the same validator set, the same balance allocations and the
same limits. The p2p network relies on this to drop peers from another chain.

### 3.5 Consensus: round-robin proof of authority

- The proposer for the block at height `h` is `validators[(h + round) % validator_count]`.
  `round` comes from the block's timestamp: it is 0 until
  `min_block_interval_ms + proposer_timeout_ms` after the parent, and goes
  up by one for each further `proposer_timeout_ms`. So when the scheduled
  validator is silent, the next one takes its turn after the timeout. With
  `proposer_timeout_ms = 0` (the library default) the schedule is strict.
- The validator set is never empty: `ValidatorSet::remove` refuses to remove
  the last member, and duplicates cannot be added.
- `agentnet-node` sets the timeout to 3 slots (`--proposer-timeout-slots`),
  so one silent validator only slows the chain: each of its turns costs
  about 4 seconds instead of 1. The chain still halts if every validator
  that could take the turn is down. `LivenessAgent` (section 6.3) still
  watches for that; the console also reports skipped turns.
- **Fork choice:** two valid blocks for one height can exist, for example
  when a slow proposer's block arrives after the next validator took its
  turn. A node then keeps the block with the lower round, and on a tie the
  lower hash (`Chain::prefers_over_tip`, `Chain::replace_tip`). Only the tip
  can be replaced; a fork deeper than one block is not resolved yet.

### 3.6 State and transaction rules

`Ledger::check` (and `apply`) require:

1. A valid signature.
2. `nonce` exactly equal to the sender's current nonce (replay protection).
3. Balance ≥ `amount + fee`, with overflow checks.
4. The recipient's balance does not overflow after the credit.

When applied: the sender is debited `amount + fee` and its nonce goes up; the
recipient is credited `amount`; **the fee is paid to the block proposer**.
Total supply does not change (a test asserts this).

### 3.7 Mempool

- **Admission** (`insert`): fee ≥ fee floor, valid signature, not already in
  the mempool, mempool not full. Nonce and balance are *not* checked here,
  because they depend on the order of inclusion in a block.
- **Selecting transactions for a block** (`select`): group by sender; visit
  the sender with the highest fee first; within each sender go in increasing
  nonce order; dry-run on a copy of the ledger and move on from that sender
  at a nonce gap or a balance shortfall. Transactions with an already used
  nonce are returned for eviction.
- The fee floor can change at runtime (`set_fee_floor`); it is the lever
  `FeeAgent` uses.

### 3.8 `Chain`: importing and producing blocks

`import_block` checks in this order, and writes only when all pass:

| # | Check | Error |
| --- | --- | --- |
| 1 | `height == tip + 1` | `BadHeight` |
| 2 | `parent == hash(tip)` | `BadParent` |
| 3 | `timestamp_ms > tip timestamp` | `BadTimestamp` |
| 3b | `timestamp_ms ≥ tip timestamp + min_block_interval_ms` (genesis setting, `0` by default; the node sets it to `--slot-ms`) | `TooEarly` |
| 4 | `proposer` holds the turn for the block's round (section 3.5) | `WrongProposer` |
| 5 | Valid block signature | `InvalidSignature` |
| 6 | Transaction count ≤ `max_block_txs` | `BlockTooLarge` |
| 7 | `tx_root` matches the block body | `BadTxRoot` |
| 8 | Every transaction applies, in order, on a copy of the ledger | the transaction's error |

After writing: the ledger is replaced by the copy, the block's transactions
are removed from the mempool, and the per-proposer block counter goes up.

`produce_block(kp, timestamp_ms)` refuses if it is not `kp`'s turn, selects
transactions from the mempool, signs the block, then **goes through
`import_block` itself**: locally produced blocks get no shortcut.

Governance operations: `add_validator`, `remove_validator`, `set_fee_floor`.

### 3.9 `ChainMetrics`

A snapshot of chain health, the agents' main input: `height`, `tip_hash`,
`tip_timestamp_ms`, `mempool_size`, `mempool_capacity`, `fee_floor`,
`max_block_txs`, `validators`, `next_proposer`, `blocks_by_proposer`,
`total_supply`. `total_supply` (`u128`) is serialized as a **decimal
string**, because many JSON decoders lose precision above 2^53 and serde's
tagged enums cannot carry `u128`.

---

## 4. Peer-to-peer network: `chain-node`

### 4.1 Inside a node

```mermaid
flowchart LR
    L["Accept loop<br/>TcpListener"] --> C1["Peer connection 1<br/>read + write"]
    D["Dial loop<br/>(reconnect, backoff)"] --> C2["Peer connection 2<br/>read + write"]
    P["Block production loop<br/>(if validator)"]
    subgraph S["Shared (Arc)"]
        CH["Mutex(Chain)"]
        PE["Mutex(peers)<br/>id → send queue"]
        SE["Mutex(Seen)<br/>ids already seen"]
        BH["best_peer_height<br/>(atomic)"]
    end
    C1 & C2 & P --> S
```

- Each connection has a reader task and a writer task; the writer takes
  messages from a bounded `mpsc` queue (1024). Sends use `try_send`: a slow
  peer misses gossip and catches up through sync, instead of stalling the
  whole node.
- Locks are `std::sync::Mutex` and are never held across an `await`. Lock
  order is always `chain` before `seen` (or separate), so there is no deadlock.
- Every task lives in one `JoinSet`; dropping the `Node` stops them all.

### 4.2 Wire protocol

Each frame = **4-byte big-endian length** + **JSON** with a `type` field.
Frames larger than **4 MiB** are refused before the body is read, and the
connection is closed.

| `type` | Fields | Meaning |
| --- | --- | --- |
| `hello` | `version`, `genesis`, `height` | First message, in both directions. |
| `tx` | `tx` | Gossip a transaction. |
| `block` | `block` | Gossip a new block. |
| `get_blocks` | `from`, `limit` | Ask for blocks starting at height `from`. |
| `blocks` | `blocks` | Reply, at most **128** blocks at a time. |
| `get_metrics` | — | Ask for metrics; allowed **before** `hello`. |
| `metrics` | `metrics` | Returns `ChainMetrics`. |
| `get_node_info` | — | Ask for a description of the node; allowed **before** `hello`. |
| `node_info` | `info` | Returns `NodeInfo`: protocol version, genesis, validator key address (if any), peer list, highest height a peer claimed, `slot_ms`, start time. It describes this node only; nothing in it went through consensus. |

Current protocol version: `PROTOCOL_VERSION = 1`.

### 4.3 Handshake

```mermaid
sequenceDiagram
    participant A as Node A
    participant B as Node B
    A->>B: hello {version, genesis, height}
    B->>A: hello {version, genesis, height}
    Note over A,B: Wrong version or genesis → close the connection
    Note over A,B: Over max_peers → close the connection
    alt B's height > A's height
        A->>B: get_blocks {from: tipA+1, limit: 128}
        B->>A: blocks [...]
    end
```

- `hello` (or a read-only request) must arrive within **10 seconds**, or the
  connection is closed.
- Before `hello`, only the three read-only requests are answered:
  `get_metrics`, `get_node_info` and `get_blocks`; any other message closes
  the connection. This lets monitoring clients (Python, the operator console)
  read a node without joining as a peer, and they cannot send transactions or
  blocks.
- A second `hello` on the same connection also closes it.

### 4.4 Gossip and loop prevention

- New transactions and blocks are forwarded to **every other peer** (not back
  to the sender).
- The `Seen` cache holds at most **50,000** ids (block hashes, transaction
  ids); the oldest are forgotten first. An id already seen is neither
  processed nor forwarded again, so gossip does not loop forever in a network
  with cycles.

### 4.5 Handling a received block

```mermaid
flowchart TD
    R["Receive block"] --> S{"Already seen?"}
    S -- yes --> X["Ignore"]
    S -- no --> T{"timestamp > now + 5s?"}
    T -- yes --> X
    T -- no --> H{"Compare with tip"}
    H -- "h ≤ tip" --> X
    H -- "h > tip + 1" --> G["Forget the block id<br/>send get_blocks to that peer"]
    H -- "h = tip + 1" --> I["Chain::import_block"]
    I -- valid --> F["Forward to the other peers"]
    I -- invalid --> W["Log a warning, keep it in Seen"]
```

### 4.6 Sync

- On `blocks`, the node imports in turn each block at height `tip + 1`, and
  stops at the first invalid one. If the batch was full (128 blocks) and had
  no error, the node asks for the next batch.
- A block at the tip's height that wins the fork choice replaces the tip.
  If the first block fails because its parent is not our tip, the node asks
  for the peer's blocks from the tip's height, so the two tips get
  compared.
- With `--data-dir`, every imported block is also written to
  `<dir>/blocks/<height>.json`, and on start the stored blocks are imported
  again through `import_block`. The directory records its genesis hash; a
  node started on a directory from another chain refuses to start. A
  validator that was given peers waits up to 10 slots for one to say hello
  before producing, so after a restart it syncs instead of building on its
  stale tip.
- Synced blocks are not gossiped again (they are old).

### 4.7 Block production

Four times per `slot` (1 second by default) a validator checks:

1. Whether it is the `next_proposer`.
2. Whether its height is ≥ `best_peer_height`. If it is behind, it waits to
   sync and does **not** produce a block on a stale tip (which would fork
   itself).
3. Whether at least one `slot` has passed since the tip's timestamp. This
   keeps blocks a slot apart even when validators' timers run out of phase,
   for example right after a stall. The node puts the slot in the genesis
   (`min_block_interval_ms`), so every node also refuses a block from a
   peer that comes less than a slot after its parent (`TooEarly`), and nodes
   started with different `--slot-ms` do not peer.
4. Timestamp = `max(now, tip timestamp + 1)`.

The new block is marked as seen, then broadcast to every peer.

### 4.8 The `agentnet-node` binary

| Flag | Default | Meaning |
| --- | --- | --- |
| `--listen` | `127.0.0.1:7000` | Listen address. |
| `--peer` | — | Peer to dial, as `ip:port` or `host:port` (for example a Docker service name); repeatable. The node reconnects on its own and resolves the name again on every dial. |
| `--validators` | `v0,v1,v2` | Validator labels in schedule order; must be the same on every node. |
| `--key` | — | Label of this node's key; leave it out to run a node that only follows the chain. |
| `--alloc` | `alice=1000000` | Genesis balance as `LABEL=AMOUNT` (repeatable). |
| `--slot-ms` | `1000` | Slot length: the least time between a block and the next one this validator produces on it. |
| `--fee-floor` | `1` | Initial fee floor. |
| `--proposer-timeout-slots` | `3` | Slots before the turn moves to the next validator; part of the genesis; `0` keeps the strict schedule. |
| `--data-dir` | — | Keep blocks here across restarts. |
| `--metrics-every` | `10` | Seconds between status log lines; `0` turns them off. |

Keys derived from labels (`insecure_from_label`) are **for development
networks only**: anyone who knows the label can sign.

---

## 5. Python bridge: `chain-py`

A `cdylib` crate built with **maturin** into `agentnet._chain` (ABI3, Python ≥
3.10). Data crosses the boundary as hex strings, integers and JSON strings,
which keeps the binding thin; the Python side parses JSON into its own
dataclasses.

| Object | Main API |
| --- | --- |
| `Keypair` | `from_seed(bytes32)`, `insecure_from_label(str)`, `.address` |
| `Chain` | `Chain(validators, allocations, *, timestamp_ms, max_block_txs, mempool_size, fee_floor)`, `.height`, `.next_proposer`, `balance`, `nonce`, `submit_transfer`, `produce_block` → JSON, `import_block(json)`, `block_json`, `metrics_json`, `add_validator`, `remove_validator`, `set_fee_floor` |
| `ChainError` | Subclass of `ValueError`; every Rust `ChainError` maps to it. |

Types for mypy live in `python/agentnet/_chain.pyi`.

---

## 6. Agent layer: `agentnet`

### 6.1 Control loop

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant A as Agent
    participant P as Policy
    participant X as ChainAdapter
    loop each step
        C->>X: metrics()
        C->>A: observe(metrics, now_ms)
        A-->>C: [Action, ...]
        loop each Action
            C->>X: metrics()  (re-read the latest state)
            C->>P: review(action, metrics, now_ms)
            alt approved
                C->>X: apply(action)
                C->>P: record_applied(action, now_ms)
            end
            C->>C: record AuditEntry
        end
    end
```

- Metrics are re-read before each agent and each action, so the `Policy`
  always judges the current state (including changes just applied in the
  same step).
- An agent that raises an exception is skipped for that step; the other
  agents still run.
- If the chain refuses to apply an action, the error is recorded in
  `AuditEntry.error`.
- An `AuditEntry` records: time, height, agent name, action, decision (with
  its reason), whether it was applied, and any error.

### 6.2 Actions (`Action`)

| Type | Fields | Effect on the chain |
| --- | --- | --- |
| `SetFeeFloor` | `floor`, `reason` | `set_fee_floor` |
| `RemoveValidator` | `address`, `reason` | `remove_validator` |
| `AddValidator` | `address`, `reason` | `add_validator` |

Adding a new action type means adding a matching rule to `Policy`; unknown
types are always rejected.

### 6.3 The agents

| Agent | Observes | Proposes |
| --- | --- | --- |
| `LivenessAgent` | Tip age (`now - tip_timestamp_ms`) and `next_proposer`. | After `strikes` consecutive observations where the tip is older than `stall_ms` with the same validator due: remove that validator. A fresh tip resets the count. |
| `FeeAgent` | Mempool fill ratio. | ≥ `high_water`: raise the fee floor by the factor `step`. ≤ `low_water` and floor > `base_floor`: lower it step by step back to `base_floor`. |
| `ModelAgent` | Metrics as JSON inside a fixed prompt. | Calls any `str -> str` function (an LLM SDK, a local model, a stub). The reply is parsed **strictly**: only a JSON list, only the three action kinds, `floor` must be a real integer (not a bool or a string), addresses must be 64 hex characters, reasons are cut at 500 characters, at most `max_actions` actions. The prompt's only input is the chain's own state. |

### 6.4 `Policy`: the fixed rules

| Rule | Parameter (`PolicyLimits`) | Default |
| --- | --- | --- |
| Fee within range | `min_fee_floor`, `max_fee_floor` | 1, 1000 |
| Each fee change within a factor | `max_fee_step_factor` | ×2.0 |
| The fee must actually change | — | — |
| Cannot remove a validator that does not exist | — | — |
| Validator set stays at or above a minimum | `min_validators` | 3 |
| Removal rate limit | `max_removals_per_window` within `removal_window_ms` | 1 per 60,000 ms |
| Only allowlisted validators may be added | `validator_allowlist` | empty (no additions) |
| Unknown action type | — | always rejected |

### 6.5 Adapters

| Adapter | Source | `apply` |
| --- | --- | --- |
| `RustChainAdapter` | `agentnet._chain.Chain` in the same process | Applies for real. Used for simulation and tests. |
| `ObserverAdapter` | `NodeClient` → `get_metrics` over TCP to a real node | Raises `NotImplementedError` (**advisory mode**): approved actions are only recorded in the log. Applying a governance change on a single node would put the nodes out of step on the validator schedule. |

`NodeClient` implements the protocol framing itself (`encode_frame`,
`read_frame`), enforces the 4 MiB limit, and skips the node's `hello` before
reading `metrics`.

### 6.6 Simulation (`agentnet.sim`)

Five validators, eight users sending random (seeded) transactions, and one
validator that goes down from tick 10. `LivenessAgent` detects that the chain
has halted, `Policy` approves the removal, and the chain carries on. Run it
with `python -m agentnet.sim --ticks 40 -v` or `agentnet-sim`.

---

## 7. Main flows

### 7.1 Life of a transaction on the network

```mermaid
sequenceDiagram
    participant U as User
    participant N1 as Node C
    participant N2 as Node B
    participant V as Validator whose turn it is
    U->>N1: submit_transaction(tx)
    N1->>N1: Mempool.insert (fee, signature, duplicate, full)
    N1->>N2: tx
    N2->>V: tx (relayed)
    V->>V: Mempool.select → produce_block → import_block
    V->>N2: block
    N2->>N2: import_block (8 checks)
    N2->>N1: block
    N1->>N1: import_block, remove tx from mempool
```

### 7.2 Recovery when a validator goes down

```mermaid
sequenceDiagram
    participant Ch as Chain
    participant L as LivenessAgent
    participant P as Policy
    participant Co as Coordinator
    Note over Ch: Validator 2 offline → chain halts at height h
    Co->>L: observe (stale tip, next = V2) → strike 1
    Co->>L: observe (stale tip, next = V2) → strike 2
    L-->>Co: RemoveValidator(V2)
    Co->>P: review → enough validators, under the rate limit → approve
    Co->>Ch: remove_validator(V2)
    Note over Ch: The round-robin schedule drops V2, the chain carries on
```

On a live network (advisory mode) the last step is only recorded in the log;
see [section 11](#11-current-limits-and-roadmap) on on-chain governance.

---

## 8. Trust and safety model

### 8.1 Trust boundaries

| Source | Trust | Measures |
| --- | --- | --- |
| Network peers | Untrusted | 4 MiB frame limit; 10 s handshake; genesis and version checks; every block goes through `import_block`; blocks more than 5 s in the future are dropped; `max_peers` limit; bounded send queues. |
| Language model replies | Untrusted | Strict parsing; every remaining action still goes through `Policy`. |
| Agents (hand-written ones too) | Untrusted | Only propose; `Policy` has hard limits and a rate limit. |
| `Policy` and `chain-core` | Trusted | Deterministic code, independent of any model, with tests. |

### 8.2 Tested invariants

- Total supply is unchanged by every transaction (fees go to the proposer).
- A block with any invalid transaction leaves the state unchanged.
- Every node in the network holds the same block at each height.
- A node with a different genesis is refused.
- Gossip messages sent before `hello` are refused and never reach the mempool.

### 8.3 Not yet protected

- Connections are not authenticated or encrypted; peers have no reputation
  score and cannot be banned.
- No detection of a validator signing two different blocks at the same
  height (equivocation), and no fork-choice rule.
- Time comes from each node's own system clock.

---

## 9. Configuration and defaults

| Component | Parameter | Default |
| --- | --- | --- |
| `GenesisConfig` | `max_block_txs` | 500 |
| | `mempool_size` | 10,000 |
| | `fee_floor` | 1 |
| | `timestamp_ms` | 0 |
| | `min_block_interval_ms` | 0 (`agentnet-node`: `--slot-ms`) |
| `NodeConfig` | `slot` | 1,000 ms |
| | `max_peers` | 32 |
| Protocol | `MAX_FRAME_BYTES` | 4 MiB |
| | `MAX_BLOCKS_PER_REPLY` | 128 |
| | `HANDSHAKE_TIMEOUT` | 10 s |
| | `MAX_CLOCK_DRIFT_MS` | 5,000 |
| | send queue per peer | 1,024 |
| | `Seen` cache | 50,000 ids |
| | reconnect backoff | 200 ms → at most 5 s |
| `LivenessAgent` | `stall_ms`, `strikes` | 10,000, 3 |
| `FeeAgent` | `high_water`, `low_water`, `step`, `base_floor` | 0.8, 0.2, 1.5, 1 |
| `ModelAgent` | `max_actions` | 3 |
| `PolicyLimits` | see [section 6.4](#64-policy-the-fixed-rules) | |

---

## 10. Testing and CI

| Layer | Where | What |
| --- | --- | --- |
| Rust unit | `#[cfg(test)]` in each module | Signatures, hex, Merkle, validator schedule, ledger, mempool, block import, genesis, metrics JSON, protocol framing. |
| Rust network | `crates/chain-node/tests/network.rs` | Real TCP on localhost: 3 validators in a line agree block by block; a late node syncs; a different genesis is refused; `get_metrics`, `get_node_info` and `get_blocks` work before `hello` without joining as a peer, gossip before `hello` is refused; peers given by host name. |
| Python unit | `tests/python/test_policy.py`, `test_agents.py`, `test_coordinator.py` | `Policy` rules, agent behaviour, model reply parsing, the coordinator applies only approved actions. |
| Python end to end | `test_integration.py` | Through the Rust extension: transfers, errors, another node importing blocks, simulated recovery. |
| Python network | `test_net.py` | `NodeClient` against a fake node and against a real `agentnet-node` process; advisory mode. |
| Operator console | `test_console.py` | Incident detectors, a proposal the policy blocks, clearing the cache when the genesis changes, the HTTP API and refusal of every write method, block hash and transaction id matching Rust, reading a real node. |

CI (`.github/workflows/ci.yml`), run on every pull request and every push to `main`:

- **rust:** `cargo fmt --check`, `cargo clippy -D warnings`, `cargo test --workspace`.
- **python** (3.10 and 3.13): `pip install -e ".[dev]"`, `ruff check`,
  `ruff format --check`, `mypy` (strict), `cargo build -p chain-node`, `pytest`,
  a simulation run.
- **docker:** builds both images, runs `docker compose up`, and waits until
  the console reads all 4 nodes and the chain passes height 5.

---

## 11. Current limits and roadmap

| Area | Today | Next step |
| --- | --- | --- |
| Governance | Agents are advisory only on a live network. | Record approved actions as signed governance transactions in blocks, so every node applies the same change at the same height. This is what lets agents act on a live network. |
| Consensus | Round-robin with a proposer timeout and a one-block fork choice; no finality. | A BFT protocol (for example Tendermint or HotStuff style) with finality, as in ARCH-BASELINE-002 section 4. |
| Network security | Plain, unauthenticated TCP. | Encrypted, authenticated transport (for example Noise), peer scoring and banning, peer discovery, equivocation detection. |
| Storage | Blocks as one JSON file per height with `--data-dir`; state is rebuilt by replaying them. | A real store (for example RocksDB or sled) with state snapshots. |
| Agent evaluation | One simulation scenario. | Run the simulation across many seeds and fault scenarios to score combinations of agents and `Policy`. |
| Operator console | Read-only, no login, published on `127.0.0.1` only. | SSO and roles in front of the read API; the ActionToken signing path (ARCH-BASELINE-002 sections 6.2, 6.3) once governance is on-chain. |

---

## 12. Operator console and the Docker network

The operator console (`python/agentnet/console`) is the operators' interface
from section 17 of ARCH-BASELINE-002, applied to what the node has today. It
**only reads**:

```mermaid
flowchart LR
    subgraph Docker["Docker network chain"]
        N0[node-0 v0] --- N1[node-1 v1] --- N2[node-2 v2] --- F[follower]
    end
    C[console: Collector] -- "get_metrics, get_node_info, get_blocks (TCP, before hello)" --> N0 & N1 & N2 & F
    C -- "policy + agents, advisory mode" --> P[proposals, incidents, audit log]
    U[Browser 127.0.0.1:8080] -- "GET /api/v1/*" --> C
```

- **Read path:** `Collector` reads every node each 2 seconds with the three
  read-only requests, picks as reference the node on the majority genesis with
  the greatest height, and serves `GET /api/v1/state`, `GET /api/v1/blocks`,
  `GET /api/v1/blocks/{h}` and the page at `/`. Nodes are read in parallel; a
  slow one does not hold up the others, and its answer is used by a later read.
- **No write path:** the HTTP server has only `GET` and `HEAD`; any other
  method gets 405. The console holds no keys. Agents run through a
  `Coordinator` whose adapter always refuses `apply`, so proposals are only
  recorded with the `Policy` decision. The sign buttons are disabled because
  the ActionToken path does not exist in the node yet.
- **Incident detectors:** node unreachable, chain stalled (tip older than 5
  slots and at least 10 seconds), a node more than 5 blocks behind, two nodes
  with different hashes at the same height, a different genesis, a node with
  no peers, a validator whose turns were skipped, mempool above 70% / 90%. Incidents close by themselves when the
  condition clears; every open, close and policy decision goes to the audit
  log with `policy_version`.
- **Differences from the section 17 mock-up:** the node runs round-robin PoA
  and has no DAG, PBFT checkpoints, epochs, stake or ActionToken yet. The
  console draws no made-up data for those parts and says they are missing;
  blocks show as COMMITTED and never as final.
- **Open decisions (section 17.3)** are left configurable or noted, not
  decided here: approver signatures (`CONSOLE_APPROVALS`, default `2-of-3`,
  shown as not settled), slashing (none), auto-approval of low-risk proposals
  (always off), an ADR for the read API.

Run the network with `docker compose up --build -d` and open
`http://127.0.0.1:8080`. To see a validator fail: `docker compose stop node-2`;
the console reports node-2 unreachable and its skipped turns while node-0
and node-1 take them, so the chain goes on. `docker compose start node-2`
reloads its blocks from its volume, syncs the rest, and the incidents close.
Blocks survive `docker compose down`; `docker compose down -v` deletes the
volumes and starts a new chain.
