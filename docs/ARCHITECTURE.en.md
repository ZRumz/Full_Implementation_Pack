# agentnet system architecture

*[Tiếng Việt](ARCHITECTURE.md) · English*

This document describes the whole architecture of Full_Implementation_Pack: a
blockchain ledger written in Rust, a peer-to-peer (p2p) network between nodes,
on-chain governance, and a Python layer of AI agents that help manage the
network. Every number and name here matches the source on this branch; when
the code changes, update this document in the same change.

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
  transactions, blocks, account state, proof-of-authority (PoA) consensus
  with time slots and fork choice.
- A p2p network so that several nodes hold one chain together.
- An AI agent layer that watches network health and **proposes** changes
  (fee floor, validator set). Every proposal must pass a fixed set of rules,
  and then becomes one validator's **vote**: a change happens only when a
  majority of validators votes for it on chain.

**Design principles**

| Principle | Where it shows in the code |
| --- | --- |
| The core has no I/O | `chain-core` opens no sockets, reads no clock and writes no disk. Time is passed in from outside. |
| Trust no peer | Blocks from the network go through the same `Chain::import_block`, with the same checks as locally produced blocks. |
| Agents only propose | Agents return `Action`s; only the `Coordinator` passes them on, and only after the `Policy` approves. |
| No single operator changes the network | An approved action is one validator's signed vote. The chain enacts it only with a strict majority of validators. |
| The rules are plain code | `Policy` contains no model, so a wrong or manipulated agent cannot get past its limits. |
| State changes are all or nothing | A block is applied to a copy of its parent's state; the copy is kept only if every rule passes. |

**Out of scope (for now):** persistent storage, Byzantine fault-tolerant
(BFT) finality, encrypted transport. See
[section 11](#11-current-limits-and-roadmap).

---

## 2. Component overview

```mermaid
flowchart TB
    subgraph PY["Python: agentnet (one per validator operator)"]
        AG["Agents<br/>LivenessAgent · FeeAgent · ModelAgent"]
        POL["Policy<br/>(hard limits)"]
        CO["Coordinator<br/>+ audit log"]
        AD1["VotingAdapter<br/>(in process)"]
        AD2["NodeVotingAdapter + NodeClient<br/>(live network)"]
        SIM["sim.py<br/>(local simulation)"]
        AG -- "propose Action" --> CO
        CO -- "review()" --> POL
        CO -- "apply() = vote" --> AD1
        CO -- "apply() = vote" --> AD2
        SIM --> CO
    end

    subgraph RS["Rust"]
        CPY["chain-py<br/>(PyO3: agentnet._chain)"]
        CORE["chain-core<br/>Chain (block tree) · Ledger · Mempool<br/>ValidatorSet (slots) · Governance"]
        NODE["chain-node<br/>Node · protocol · agentnet-node binary"]
        CPY --> CORE
        NODE --> CORE
    end

    AD1 --> CPY
    AD2 -- "TCP: get_metrics · submit_vote" --> NODE
    NODE <-- "TCP: hello · tx · vote · block · get_blocks" --> PEERS["Other nodes"]
```

| Path | Language | Role |
| --- | --- | --- |
| `crates/chain-core` | Rust | Data types, cryptography, validity rules, state, mempool, slot schedule, fork choice, governance. |
| `crates/chain-node` | Rust (tokio) | P2p node: TCP connections, gossip, fork-aware sync, slot-based block production; the `agentnet-node` binary. |
| `crates/chain-py` | Rust (PyO3) | Exposes `chain-core` to Python as `agentnet._chain`. |
| `python/agentnet` | Python | Agents, `Policy`, `Coordinator`, adapters, network client, simulation. |
| `tests/python` | Python | Unit and end-to-end tests (through the extension and against real nodes). |
| `.github/workflows/ci.yml` | YAML | CI for both Rust and Python. |

---

## 3. Ledger core: `chain-core`

### 3.1 Modules

| Module | Contents |
| --- | --- |
| `crypto` | `Hash` (SHA-256), `Address` (32-byte ed25519 public key), `Keypair`. Hashes and addresses serialize as hex strings. |
| `tx` | `Transaction`: a signed value transfer. |
| `block` | `BlockHeader`, `Block`, `BlockTemplate`, `tx_root`, `gov_root`, `merkle_root`. |
| `state` | `Ledger`: balance and nonce of each account. |
| `mempool` | `Mempool`: pending transactions and pending governance votes. |
| `consensus` | `ValidatorSet`: who owns each slot, and how many slots each validator owns in a range. |
| `governance` | `GovAction`, `GovVote`, `Governance` (pending proposals, enactment), `GovEvent`. |
| `chain` | `Chain` (block tree and fork choice), `ChainState`, `GenesisConfig`, `ChainMetrics`, `ImportOutcome`. |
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
    class GovVote {
        action: GovAction
        voter: Address
        expires_at: u64
        signature: Bytes64
        id() Hash
    }
    class BlockHeader {
        height: u64
        parent: Hash
        slot: u64
        timestamp_ms: u64
        tx_root: Hash
        gov_root: Hash
        proposer: Address
        hash() Hash
    }
    class Block {
        header: BlockHeader
        txs: Vec~Transaction~
        votes: Vec~GovVote~
        signature: Bytes64
    }
    class ChainState {
        ledger: Ledger
        validators: ValidatorSet
        fee_floor: u64
        governance: Governance
        missed_in_a_row: Map
        blocks_by_proposer: Map
    }
    class Chain {
        entries: Map~Hash, Block + ChainState~
        canonical: Vec~Hash~
        mempool: Mempool
        slot_ms: u64
    }
    Block *-- BlockHeader
    Block *-- Transaction
    Block *-- GovVote
    Chain *-- Block
    Chain *-- ChainState : one per block
```

### 3.3 Signatures and hashing

- **Signed bytes** have a fixed layout (not JSON) and start with a domain
  tag, so a signature for one kind of object is never valid for another:
  - Transaction: `"agentnet/tx/v1" ‖ from ‖ to ‖ amount ‖ fee ‖ nonce` (big-endian integers).
  - Block header: `"agentnet/block/v2" ‖ height ‖ parent ‖ slot ‖ timestamp_ms ‖ tx_root ‖ gov_root ‖ proposer`.
  - Vote: `"agentnet/vote/v1" ‖ action ‖ voter ‖ expires_at`, where `action`
    is a one-byte kind (1 fee floor, 2 add, 3 remove) followed by its field.
- **Transaction id** and **vote id** = SHA-256 of the signed bytes followed by the signature.
- **Proposal id** = SHA-256 of `"agentnet/gov-action/v1" ‖ action`: every
  vote for the same action counts toward the same proposal.
- **Block hash** = SHA-256 of the header's signed bytes.
- **Verification** uses ed25519 `verify_strict` to reject malformed signatures.
- **Merkle root** (`tx_root` over transaction ids, `gov_root` over vote ids):
  leaves carry prefix `0x00`, inner nodes `0x01` (so a leaf cannot pose as
  an inner node); an odd node is paired with itself; an empty list gives
  `Hash::ZERO`.

### 3.4 Genesis block

Block 0 has no signature. Its `parent` field points to no block; instead it
holds the **genesis configuration commitment**: SHA-256 of
`"agentnet/genesis/v2"` followed by the canonical JSON of `GenesisConfig`
(allocations sorted first). So two nodes share a genesis hash if and only if
they start from the same validator set, balances, slot length and limits.
The p2p network relies on this to drop peers from another chain.

### 3.5 Consensus: time slots and fork choice

- **Slots.** Time is cut into slots of `slot_ms` (part of the genesis).
  Slot `s` covers `[s·slot_ms, (s+1)·slot_ms)` and belongs to
  `validators[s % n]`, using the validator set of the block being built on.
- **A block names its slot.** `slot` must equal `timestamp_ms / slot_ms` and
  be greater than the parent's slot. So a validator that is offline only
  leaves its own slots empty; the next owner builds on the last block and
  **the chain keeps going**.
- **The validator set is never empty:** removing the last member fails, and
  duplicates cannot be added.
- **Fork choice.** Every valid block is kept in a tree. The canonical tip is
  the block with the greatest height; on a tie, the one with the earlier
  slot, then the lower hash. Every node ranks branches the same way, so
  nodes that have seen the same blocks agree on the tip.
- **Reorgs.** When another branch becomes the best, the chain switches to it.
  The transactions and votes of the dropped blocks go back into the mempool,
  and those included in the new branch are removed from it.
- **Liveness data.** For each validator, the state counts the slots it has
  **missed in a row** since its last block. When a block at slot `s` follows
  a parent at slot `p`, each owner of a slot in `(p, s)` gets one miss per
  owned slot, counting at most the last `n` slots of the gap (so after a
  long outage of the whole network nobody looks like a serial absentee). The
  proposer's count goes back to 0. `LivenessAgent` reads these numbers.

### 3.6 State and transaction rules

`Ledger::check` (and `apply`) require:

1. A valid signature.
2. `nonce` exactly equal to the sender's current nonce (replay protection).
3. Balance ≥ `amount + fee`, with overflow checks.
4. The recipient's balance does not overflow after the credit.

When applied: the sender is debited `amount + fee` and its nonce goes up; the
recipient is credited `amount`; **the fee is paid to the block proposer**.
Total supply does not change (a test asserts this).

### 3.7 On-chain governance

| Action (`GovAction`, JSON `kind`) | Effect when enacted |
| --- | --- |
| `set_fee_floor {floor}` | The mempool's minimum fee becomes `floor`. |
| `add_validator {address}` | The address joins the validator set. |
| `remove_validator {address}` | The address leaves the validator set. |

- **Votes.** A `GovVote` is signed by a validator and is live through block
  `expires_at`. Votes travel in block bodies (at most **64** per block). A
  block's votes are checked against its parent's state: valid signature,
  voter is a current validator, not expired, `expires_at` at most
  **1,000** blocks ahead, and not already recorded for this voter and
  action. One bad vote makes the whole block invalid.
- **Majority.** After a block's votes are recorded, each pending proposal
  that has live votes from at least `n/2 + 1` of the current `n` validators
  is **enacted** in that same block, in proposal-id order. The validator set
  used for counting is the one from before the block, so one enactment does
  not change the threshold of another in the same block.
- **Fixed limits (`GovRules`, in genesis).** Every enactment is checked before it
  applies: the fee floor stays within `[min, max]`; one change may not exceed the
  factor `max_fee_step_factor`; a removal may not leave fewer than
  `min_validators` validators; additions must be in `validator_allowlist`. A
  breach is recorded as a failure (`enacted: false`). The limits are part of the
  genesis commitment, so changing them means a new chain.
- **Failure is recorded, not fatal.** If an enactment fails (for example,
  removing the last validator), the block stays valid and a `GovEvent` with
  `enacted: false` and the error is stored. Every outcome is kept as a
  `GovEvent {height, action, voters, enacted, error}` (the last **32**).
- **Clean-up.** Expired votes and votes from removed validators are pruned;
  an enacted proposal is removed; a validator that leaves also leaves
  `missed_in_a_row`.
- **Takes effect from the next block.** Changes apply to blocks after the
  enacting block, so every node switches schedule and fee floor at the same
  height.

### 3.8 Mempool

- **Transactions** (`insert(tx, fee_floor)`): fee ≥ the fee floor of the
  canonical tip's state, valid signature, not already in the mempool, mempool
  not full. Nonce and balance are *not* checked here, because they depend on
  the order of inclusion in a block.
- **Selecting transactions for a block** (`select`): group by sender; visit
  the sender with the highest fee first; within each sender go in increasing
  nonce order; dry-run on a copy of the ledger and move on from that sender
  at a nonce gap or a balance shortfall. Transactions with an already used
  nonce are returned for eviction.
- **Votes** (`insert_vote`): valid signature, not already in the pool, at most
  **4,096** pending votes. Validator membership and expiry are checked when
  a block is built and when it is imported.
- **Selecting votes for a block** (`select_votes`): for each (action, voter)
  keep the vote that lives longest; drop expired votes and votes already
  recorded on chain; skip votes from non-validators and votes over the TTL
  limit.

### 3.9 `Chain`: importing and producing blocks

`import_block` returns `Known`, `Extended`, `Reorg {depth}` or `SideChain`.
A block whose parent is unknown is refused with `UnknownParent` (the node
then fetches the missing blocks). Otherwise the block is checked against
**its parent's** state, in this order:

| # | Check | Error |
| --- | --- | --- |
| 1 | `height == parent height + 1` | `BadHeight` |
| 2 | `slot == timestamp_ms / slot_ms` and `slot > parent slot` | `BadSlot` |
| 3 | `proposer` owns `slot` in the parent's validator set | `WrongProposer` |
| 4 | Valid block signature | `InvalidSignature` |
| 5 | Transaction count ≤ `max_block_txs` | `BlockTooLarge` |
| 6 | `tx_root` matches the transactions | `BadTxRoot` |
| 7 | `gov_root` matches the votes | `BadGovRoot` |
| 8 | Every transaction applies, in order | the transaction's error |
| 9 | Liveness counters updated (section 3.5) | — |
| 10 | Votes recorded, then proposals with a majority enacted (section 3.7) | the vote's error |

The result is a new `ChainState` stored with the block. Then fork choice
decides whether the canonical tip moves (section 3.5).

`produce_block(kp, timestamp_ms)` refuses if the slot is not after the tip's
slot or `kp` does not own it, selects transactions and votes from the
mempool, signs the block, then **goes through `import_block` itself**:
locally produced blocks get no shortcut.

There is no direct way to change the fee floor or the validator set: the
only path is votes in blocks.

### 3.10 `ChainMetrics`

A snapshot of chain health, the agents' main input:

| Field | Meaning |
| --- | --- |
| `height`, `tip_hash`, `tip_slot`, `tip_timestamp_ms`, `slot_ms` | Canonical tip and slot length. |
| `mempool_size`, `mempool_capacity`, `pending_votes` | Pool load. |
| `fee_floor`, `max_block_txs`, `validators` | Current parameters. |
| `blocks_by_proposer`, `missed_in_a_row` | Per-validator production and absence. |
| `pending_proposals` | Each open proposal: `action`, `voters` with a live vote, `votes_needed`. |
| `governance_events` | Recent enacted or failed proposals. |
| `total_supply` | Sum of balances, serialized as a **decimal string** (many JSON decoders lose precision above 2^53, and serde's tagged enums cannot carry `u128`). |

---

## 4. Peer-to-peer network: `chain-node`

### 4.1 Inside a node

```mermaid
flowchart LR
    L["Accept loop<br/>TcpListener"] --> C1["Peer connection 1<br/>read + write"]
    D["Dial loop<br/>(reconnect, backoff)"] --> C2["Peer connection 2<br/>read + write"]
    P["Slot producer<br/>(if validator)"]
    subgraph S["Shared (Arc)"]
        CH["Mutex(Chain)"]
        PE["Mutex(peers)<br/>id → send queue"]
        SE["Mutex(Seen)<br/>ids already seen"]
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
| `hello` | `version`, `genesis`, `height` | First message between peers, in both directions. |
| `tx` | `tx` | Gossip a transaction. |
| `vote` | `vote` | Gossip a governance vote. |
| `block` | `block` | Gossip a block. |
| `get_blocks` | `from`, `limit` | Ask for canonical blocks starting at height `from`. |
| `blocks` | `blocks` | Reply, at most **128** blocks at a time. |
| `get_metrics` | — | Client: ask for metrics. |
| `metrics` | `metrics` | Returns `ChainMetrics`. |
| `submit_tx` | `tx` | Client: submit a signed transaction. |
| `submit_vote` | `vote` | Client: submit a signed vote. |
| `submitted` | `id` | Accepted; the id of the transaction or vote. |
| `rejected` | `reason` | Refused, with the error text. |
| `get_node_info` | — | Client: ask for a description of the node. |
| `node_info` | `info` | Returns `NodeInfo`: protocol version, genesis, validator key address (if any), number of peers (not their addresses), highest height a peer claimed, `slot_ms`, start time. It describes this node only; nothing in it went through consensus. |

Current protocol version: `PROTOCOL_VERSION = 2`.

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
        A->>B: get_blocks {from: heightA − 16, limit: 128}
        B->>A: blocks [...]
    end
```

- `hello` (or a client message) must arrive within **10 seconds**, or the
  connection is closed.
- Before `hello`, only the client messages are answered: the read-only
  `get_metrics`, `get_node_info` and `get_blocks`, and `submit_tx` and
  `submit_vote`; any other message closes the connection. This lets clients
  (Python agents, the operator console) read a node and submit signed votes
  without joining as a peer. Submissions are signed by their author and checked
  exactly like gossip, then gossiped on.
- A second `hello` on the same connection also closes it.

### 4.4 Gossip and loop prevention

- Transactions, votes and blocks that are new and valid are forwarded to
  **every other peer** (not back to the sender). Side-chain blocks are
  forwarded too, so every node can apply fork choice itself.
- The `Seen` cache holds at most **50,000** ids (block hashes, transaction
  ids, vote ids); the oldest are forgotten first. An id already seen is
  neither processed nor forwarded again, so gossip does not loop forever in
  a network with cycles.

### 4.5 Handling a received block

```mermaid
flowchart TD
    R["Receive block"] --> S{"Already seen?"}
    S -- yes --> X["Ignore"]
    S -- no --> T{"timestamp > now + 5s?"}
    T -- yes --> X
    T -- no --> I["Chain::import_block"]
    I -- "extended / reorg / side_chain" --> F["Forward to the other peers"]
    I -- "known" --> X
    I -- "unknown parent" --> G["Forget the block id<br/>get_blocks from about 16 below<br/>where the branches may part"]
    I -- invalid --> W["Log a warning, keep it in Seen"]
```

### 4.6 Sync

- On `blocks`, the node imports each block in turn and stops at the first
  invalid one. If the batch was full (128 blocks), it asks for the next one.
- If the **first** block of a batch has an unknown parent, the fork point is
  further back: the node asks for the window 128 blocks earlier, until the
  branches meet.
- Synced blocks are not gossiped again.
- **Storage:** with `--data-dir`, the node writes its canonical blocks to
  `<dir>/blocks/<height>.json` (written to a temporary name, then renamed).
  After a reorg it rewrites the replaced heights and deletes stored blocks
  above the new tip. On start the stored blocks are imported again through
  `import_block`, so a damaged or edited file is caught like a block from a
  peer, and loading stops there. The directory records its genesis hash; a
  node started on a directory from another chain refuses to start.

### 4.7 Block production

A validator wakes about four times per slot. When the current slot is after
the tip's slot and this validator owns it (in the tip state's validator
set), it calls `produce_block(kp, now)`, marks the block as seen and
broadcasts it. No node waits on what its peers claim, so a lying peer cannot
stall production. One exception covers restarts: a validator that was given
peers and has none yet waits up to 10 slots for one to finish `hello`, so it
syncs before building on a stale tip of its own.

### 4.8 The `agentnet-node` binary

| Flag | Default | Meaning |
| --- | --- | --- |
| `--listen` | `127.0.0.1:7000` | Listen address. |
| `--peer` | — | Peer to dial, as `ip:port` or `host:port` (for example a Docker service name); repeatable. The node reconnects on its own and resolves the name again on every dial. |
| `--validators` | `v0,v1,v2` | Validator labels in schedule order; must be the same on every node. |
| `--key` | — | Label of this node's key; leave it out to run a node that only follows the chain. |
| `--alloc` | `alice=1000000` | Genesis balance as `LABEL=AMOUNT` (repeatable). |
| `--slot-ms` | `1000` | Slot length; part of the genesis, so the same on every node. |
| `--fee-floor` | `1` | Initial fee floor. |
| `--data-dir` | — | Keep blocks here across restarts (section 4.6). |
| `--metrics-every` | `10` | Seconds between status log lines; `0` turns them off. |

The node stops on Ctrl-C and on SIGTERM, which is what `docker stop` sends.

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
| `Chain` | `Chain(validators, allocations, *, timestamp_ms, slot_ms, max_block_txs, mempool_size, fee_floor)`, `.height`, `.slot_ms`, `slot_owner(slot)`, `balance`, `nonce`, `submit_transfer`, `cast_vote(kp, action_json, expires_at)`, `submit_vote(vote_json)`, `produce_block` → JSON, `import_block(json)` → `"known"`/`"extended"`/`"reorg"`/`"side_chain"`, `block_json`, `metrics_json` |
| `sign_vote(kp, action_json, expires_at)` | Returns a signed vote as JSON, ready for a node's `submit_vote`. |
| `ChainError` | Subclass of `ValueError`; every Rust `ChainError` maps to it. |

Types for mypy live in `python/agentnet/_chain.pyi`.

---

## 6. Agent layer: `agentnet`

### 6.1 Control loop

Each validator operator runs its own `Coordinator`, with its own agents,
`Policy` and key.

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant A as Agent
    participant P as Policy
    participant X as Voting adapter
    participant Ch as Chain
    loop each step
        C->>X: metrics()
        C->>A: observe(metrics, now_ms)
        A-->>C: [Action, ...]
        loop each Action
            C->>X: metrics()  (re-read the latest state)
            C->>P: review(action, metrics, now_ms)
            alt approved
                C->>X: apply(action)
                X->>Ch: signed vote (unless one is still live)
                C->>P: record_applied(action, now_ms)
            end
            C->>C: record AuditEntry
        end
    end
    Note over Ch: Enacted when a majority of validators voted
```

- Metrics are re-read before each agent and each action, so the `Policy`
  always judges the current state.
- An agent that raises an exception is skipped for that step; the other
  agents still run.
- If the vote is refused, the error is recorded in `AuditEntry.error`.
- An `AuditEntry` records: time, height, agent name, action, decision (with
  its reason), whether it was applied (voted), and any error.

### 6.2 Actions (`Action`)

| Type | Fields | On-chain form |
| --- | --- | --- |
| `SetFeeFloor` | `floor`, `reason` | `{"kind": "set_fee_floor", "floor": …}` |
| `RemoveValidator` | `address`, `reason` | `{"kind": "remove_validator", "address": …}` |
| `AddValidator` | `address`, `reason` | `{"kind": "add_validator", "address": …}` |

The `reason` stays in the audit log and is not part of the vote, so votes
for the same change count together whatever reason each operator's agent
gave. Adding a new action type means adding a matching `Policy` rule and a
`GovAction` case in Rust; unknown types are always rejected.

### 6.3 The agents

| Agent | Observes | Proposes |
| --- | --- | --- |
| `LivenessAgent` | `missed_in_a_row` for each validator. | Remove a validator that missed its last `max_missed` (3) slots in a row; the same removal is not proposed again within `cooldown_ms` (30 s). Every node computes the same counts from the same blocks, so different operators' agents reach the same conclusion. |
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

The `Policy` is this operator's own limit. The chain enforces its own rules
on top, fixed in genesis (`GovRules`, section 3.7): a strict majority; the fee
floor range and step; a minimum validator count; an allowlist for additions.
An enactment that breaks a chain rule is recorded as `enacted: false` with the
reason. The removal rate limit exists only in `Policy`.

### 6.5 Adapters

| Adapter | Source | `apply` |
| --- | --- | --- |
| `VotingAdapter` | `agentnet._chain.Chain` in the same process | Casts this validator's vote with `cast_vote`. Used for simulation and tests. |
| `NodeVotingAdapter` | `NodeClient` over TCP to the operator's node | Signs the vote locally with `sign_vote` and sends it with `submit_vote`; the node gossips it. |
| `ObserverAdapter` | `NodeClient` to a node that is not a validator | Raises `NotImplementedError` (**observer mode**): approved actions are only logged, since only validators' votes count. |

Both voting adapters derive from `VoteCaster`: a vote that is still live is
not cast again, so an agent that proposes the same thing every step does
not flood the vote pool. A vote lives for `ttl_blocks` blocks (20 by
default).

`NodeClient` implements the protocol framing itself (`encode_frame`,
`read_frame`), enforces the 4 MiB limit, skips the node's `hello`, and
raises `SubmissionRejected` when the node answers `rejected`.

### 6.6 Simulation (`agentnet.sim`)

Five validators, each with its own operator (`Coordinator`, agents,
`Policy`, key); eight users sending random (seeded) transactions; one slot
per tick. From tick 10 validator 2 and its operator go offline. The chain
skips that validator's slots, its `missed_in_a_row` grows, every online
operator's `LivenessAgent` proposes the removal, each `Policy` approves it,
four votes reach the chain and the removal is enacted. Run it with
`python -m agentnet.sim --ticks 40 -v` or `agentnet-sim`.

---

## 7. Main flows

### 7.1 Life of a transaction on the network

```mermaid
sequenceDiagram
    participant U as User
    participant N1 as Node C
    participant N2 as Node B
    participant V as Slot owner
    U->>N1: submit_tx(tx)
    N1->>N1: Mempool.insert (fee, signature, duplicate, full)
    N1-->>U: submitted {id}
    N1->>N2: tx
    N2->>V: tx (relayed)
    V->>V: Mempool.select → produce_block → import_block
    V->>N2: block
    N2->>N2: import_block (checks against the parent's state)
    N2->>N1: block
    N1->>N1: import_block, remove tx from mempool
```

### 7.2 Removing an offline validator by vote

```mermaid
sequenceDiagram
    participant Ch as Chain (every node)
    participant O1 as Operator 1 (agents + Policy)
    participant O2 as Operator 2
    participant O3 as Operator 3
    Note over Ch: V4 offline → its slots are skipped, the chain keeps going
    Note over Ch: missed_in_a_row[V4] grows by one per skipped slot
    O1->>Ch: LivenessAgent → Policy approves → vote RemoveValidator(V4)
    O2->>Ch: vote RemoveValidator(V4)
    Note over Ch: 2 of 5 votes: proposal pending
    O3->>Ch: vote RemoveValidator(V4)
    Note over Ch: 3 of 5 = majority → enacted in this block
    Note over Ch: From the next block the schedule has 4 validators
```

---

## 8. Trust and safety model

### 8.1 Trust boundaries

| Source | Trust | Measures |
| --- | --- | --- |
| Network peers | Untrusted | 4 MiB frame limit; 10 s handshake; genesis and version checks; every block goes through `import_block`; blocks more than 5 s in the future are dropped; `max_peers` limit; bounded send queues. |
| Clients (before `hello`) | Untrusted | May only read metrics and submit signed items, which are checked like gossip. |
| Language model replies | Untrusted | Strict parsing; every remaining action still goes through `Policy`. |
| Agents (hand-written ones too) | Untrusted | Only propose; `Policy` has hard limits and a rate limit. |
| A single validator operator | Partly trusted | Its vote is one of `n`; a change needs a strict majority. |
| `Policy` and `chain-core` | Trusted | Deterministic code, independent of any model, with tests. |

### 8.2 Tested invariants

- Total supply is unchanged by every transaction (fees go to the proposer).
- A block with any invalid transaction or vote leaves the state unchanged.
- An offline validator does not halt the chain; its slots are skipped.
- A minority of votes enacts nothing; a majority enacts exactly once, at
  the same height on every node.
- Nodes that build separate branches converge on the same tip after they
  connect; a reorg returns dropped transactions to the mempool.
- A node with a different genesis is refused.
- Gossip messages sent before `hello` are refused and never reach the pools.

### 8.3 Not yet protected

- Connections are not authenticated or encrypted; peers have no reputation
  score and cannot be banned.
- No finality: any block can in principle be reverted by a longer branch.
- No detection or penalty for a validator signing two blocks for one slot
  (equivocation).
- Time comes from each node's own system clock; slot ownership assumes the
  clocks are roughly in step (blocks more than 5 s ahead are refused).
- Each block keeps a full copy of its state in memory; nothing is pruned
  yet.

---

## 9. Configuration and defaults

| Component | Parameter | Default |
| --- | --- | --- |
| `GenesisConfig` | `slot_ms` | 1,000 (0 is refused) |
| | `max_block_txs` | 500 |
| | `mempool_size` | 10,000 |
| | `fee_floor` | 1 |
| | `timestamp_ms` | 0 |
| Governance | `votes_needed(n)` | `n/2 + 1` |
| | `GovRules` (defaults) | fee 1–1 000, step ×2, at least 3 validators, empty allowlist |
| | `MAX_VOTE_TTL` | 1,000 blocks |
| | `MAX_BLOCK_VOTES` | 64 |
| | `MAX_GOV_EVENTS` | 32 |
| Mempool | `MAX_PENDING_VOTES` | 4,096 |
| `NodeConfig` | `max_peers` | 32 |
| Protocol | `MAX_FRAME_BYTES` | 4 MiB |
| | `MAX_BLOCKS_PER_REPLY` | 128 |
| | `HANDSHAKE_TIMEOUT` | 10 s |
| | `MAX_CLOCK_DRIFT_MS` | 5,000 |
| | sync overlap | 16 blocks |
| | send queue per peer | 1,024 |
| | `Seen` cache | 50,000 ids |
| | reconnect backoff | 200 ms → at most 5 s |
| `LivenessAgent` | `max_missed`, `cooldown_ms` | 3, 30,000 |
| `FeeAgent` | `high_water`, `low_water`, `step`, `base_floor` | 0.8, 0.2, 1.5, 1 |
| `ModelAgent` | `max_actions` | 3 |
| Voting adapters | `ttl_blocks` | 20 |
| `PolicyLimits` | see [section 6.4](#64-policy-the-fixed-rules) | |

---

## 10. Testing and CI

| Layer | Where | What |
| --- | --- | --- |
| Rust unit | `#[cfg(test)]` in each module | Signatures, hex, Merkle, slot ownership, ledger, mempool and vote selection, governance (majority, expiry, vote rules, failed enactment), block import, skipped slots, fork choice and reorg, genesis, metrics JSON, protocol framing. |
| Rust network | `crates/chain-node/tests/network.rs` | Real TCP on localhost: 3 validators in a line agree and a late node syncs; with one validator offline the chain continues and the other two vote it out; two partitioned validators converge after connecting; a different genesis is refused; clients can read and submit before `hello`, gossip before `hello` is refused; `get_node_info` and `get_blocks` before `hello`, with no peer addresses in the answer; peers given by host name; a restart from `--data-dir`, a directory from another chain, a damaged file, a validator restarted from disk catching up, a reorg rewriting the stored blocks. |
| Python unit | `tests/python/test_policy.py`, `test_agents.py`, `test_coordinator.py` | `Policy` rules, agent behaviour, model reply parsing, the coordinator passes on only approved actions. |
| Python end to end | `test_integration.py` | Through the Rust extension: transfers, errors, block import, reorg, majority votes, the voting adapter, the full simulation. |
| Python network | `test_net.py` | `NodeClient` against a fake node; two real `agentnet-node` processes where Python agents on each validator vote a fee change into effect. |
| Operator console | `test_console.py` | Incident detectors, a removal proposal the policy blocks, clearing the cache when the genesis changes, the HTTP API and refusal of every write method, block hash and transaction id matching Rust, reading a real node, a slow node not holding up the others. |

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
| Finality | Longest chain with slots; blocks can be reverted by a longer branch. | A BFT layer (for example Tendermint or HotStuff style) or a finality gadget over the slot chain. |
| Network security | Plain, unauthenticated TCP. | Encrypted, authenticated transport (for example Noise), peer scoring and banning, peer discovery, equivocation detection and evidence. |
| Storage | Canonical blocks as one JSON file per height with `--data-dir`; state is rebuilt by replaying them. One full state per block in memory. | A real store (for example RocksDB or sled) with state snapshots; prune old side branches and states. |
| Governance | Three action kinds; strict majority; fixed limits in genesis. | An on-chain removal rate limit (per block); more parameters (block size, slot length at an epoch boundary), different thresholds per action. |
| Agent evaluation | One simulation scenario. | Run the simulation across many seeds and fault scenarios to score combinations of agents and `Policy`. |
| Operator console | Read-only, no login, published on `127.0.0.1` only. `sso.py` trusts the user header only from listed proxies and takes roles from an explicit file; no proxy or IdP is set up yet. | SSO and roles in front of the read API; the ActionToken signing path (ARCH-BASELINE-002 sections 6.2, 6.3). |

---

## 12. Operator console and the Docker network

The operator console (`python/agentnet/console`) is the operators' interface
from section 17 of ARCH-BASELINE-002, applied to what the node has today. It
**only reads**:

```mermaid
flowchart LR
    subgraph Docker["Docker network chain"]
        N0[node-0 v0] --- N1[node-1 v1] --- N2[node-2 v2] --- F[follower]
        N0 --- N2
        N0 --- F
        N1 --- F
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
  the ActionToken path does not exist in the node yet. The modules
  `agentnet.action_token`, `agentnet.rbap` and `agentnet.risk` exist in the
  console code. `GET /api/v1/action-tokens` reads the list and audit log through
  RBAP, but with no sign-in it answers 403 to every request. There is no write
  path, and the modules are not connected to the node.
- **Incident detectors:** node unreachable, chain stalled (tip older than 5
  slots and at least 10 seconds), a node more than 5 blocks behind, two nodes
  with different hashes at the same height, a different genesis, a node with
  no peers, a validator that missed at least 2 of its slots in a row (by the
  chain's own count, `missed_in_a_row`), mempool above 70% / 90%. Incidents close by themselves when the
  condition clears; every open, close and policy decision goes to the audit
  log with `policy_version`.
- **Differences from the section 17 mock-up:** the node runs slot-based PoA
  with longest-chain fork choice and on-chain governance votes, and has no DAG, PBFT checkpoints, epochs, stake or ActionToken yet. The
  console draws no made-up data for those parts and says they are missing;
  blocks show as COMMITTED and never as final.
- **Open decisions (section 17.3)** are left configurable or noted, not
  decided here: approver signatures (`CONSOLE_APPROVALS`, default `2-of-3`,
  shown as not settled), slashing (none), auto-approval of low-risk proposals
  (always off), an ADR for the read API.

Run the network with `docker compose up --build -d` and open
`http://127.0.0.1:8080`. To see a validator fail: `docker compose stop node-2`;
the console reports node-2 unreachable and, after two of its slots, the
missed slots, while node-0 and node-1 go on producing in theirs. The
console's liveness agent proposes removing node-2, and the policy blocks it
because three validators is the minimum. `docker compose start node-2`
reloads its blocks from its volume, syncs the rest, and the incidents close.
Blocks survive `docker compose down`; `docker compose down -v` deletes the
volumes and starts a new chain.
