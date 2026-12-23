//! Peer-to-peer networking for the agentnet ledger.
//!
//! Nodes talk over plain TCP. Each message is a JSON document behind a 4-byte
//! big-endian length prefix (see [`protocol`]). A connection opens with a
//! `Hello` that carries the genesis hash, so nodes on different chains drop
//! each other at once. After that, peers gossip new transactions and blocks
//! and fetch missing blocks with `GetBlocks`.
//!
//! The node trusts no peer: every block goes through
//! [`chain_core::Chain::import_block`], the same checks a locally produced
//! block passes.

pub mod node;
pub mod protocol;

pub use node::{Node, NodeConfig};
pub use protocol::{Message, PROTOCOL_VERSION};
