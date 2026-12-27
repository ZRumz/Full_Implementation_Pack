//! Peer-to-peer networking for the agentnet ledger.
//!
//! Nodes talk over plain TCP. Each message is a JSON document behind a 4-byte
//! big-endian length prefix (see [`protocol`]). A connection opens with a
//! `Hello` that carries the genesis hash, so nodes on different chains drop
//! each other at once. After that, peers gossip new transactions and blocks
//! and fetch missing blocks with `GetBlocks`.
//!
//! Read-only requests (`GetMetrics`, `GetNodeInfo` and `GetBlocks`) are
//! answered before `Hello` too, so monitoring tools such as the operator
//! console can read a node without joining the network as a peer. Agents
//! send `ProposeAction` the same way: they hold no key, and the node signs
//! (see [`agent`]).
//!
//! The node trusts no peer: every block goes through
//! [`chain_core::Chain::import_block`], the same checks a locally produced
//! block passes.

pub mod agent;
pub mod dagnet;
pub mod keys;
pub mod node;
pub mod protocol;
pub mod store;

pub use node::{Node, NodeConfig};
pub use protocol::{Message, NodeInfo, PROTOCOL_VERSION};
