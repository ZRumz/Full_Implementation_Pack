//! Core ledger for the agent-managed network.
//!
//! This crate is deliberately free of networking and I/O. It owns the data
//! types (transactions, blocks, governance votes), the rules that decide
//! whether they are valid, a slot-based proof-of-authority schedule with
//! fork choice, on-chain governance, and the account state.
//! Higher layers (the Python agents, a future p2p node) drive it through
//! [`Chain`].

pub mod block;
pub mod chain;
pub mod consensus;
pub mod dag;
pub mod finality;
pub mod gossip;
pub mod crypto;
pub mod error;
pub mod governance;
pub mod mempool;
pub mod state;
pub mod tx;

pub use block::{Block, BlockHeader, BlockTemplate};
pub use chain::{Chain, ChainMetrics, ChainState, GenesisConfig, ImportOutcome, PendingProposal};
pub use consensus::ValidatorSet;
pub use crypto::{Address, Hash, Keypair};
pub use error::{ChainError, Result};
pub use governance::{GovAction, GovEvent, GovVote};
pub use mempool::Mempool;
pub use state::Ledger;
pub use tx::Transaction;
