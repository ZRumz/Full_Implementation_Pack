//! Python bindings for `chain-core`, imported as `agentnet._chain`.
//!
//! Data crosses the boundary as hex strings, ints and JSON text, which keeps
//! the binding thin: the Python side parses JSON into its own dataclasses.
//!
//! A production build holds no keys: `Keypair`, `sign_vote`,
//! `Chain.submit_transfer`, `Chain.cast_vote` and `Chain.produce_block` exist
//! only with the `insecure-sim` feature, for the simulator and tests. Agents
//! on a live network send unsigned proposals to their node, which signs.

use std::collections::HashMap;

use chain_core as core;
use pyo3::create_exception;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

create_exception!(_chain, ChainError, PyValueError);

fn err(e: core::ChainError) -> PyErr {
    ChainError::new_err(e.to_string())
}

fn addr(s: &str) -> PyResult<core::Address> {
    core::Address::from_hex(s).map_err(err)
}

fn json<T: serde::Serialize>(v: &T) -> PyResult<String> {
    serde_json::to_string(v).map_err(|e| PyValueError::new_err(e.to_string()))
}

fn parse<T: serde::de::DeserializeOwned>(s: &str) -> PyResult<T> {
    serde_json::from_str(s).map_err(|e| ChainError::new_err(e.to_string()))
}

/// An ed25519 signing key. Simulation builds only.
#[cfg(feature = "insecure-sim")]
#[pyclass(name = "Keypair", module = "agentnet._chain", frozen)]
struct PyKeypair(core::Keypair);

#[cfg(feature = "insecure-sim")]
#[pymethods]
impl PyKeypair {
    /// Build a key from a 32-byte secret seed.
    #[staticmethod]
    fn from_seed(seed: [u8; 32]) -> Self {
        PyKeypair(core::Keypair::from_seed(seed))
    }

    /// Deterministic key derived from a label. For tests and simulations
    /// only: anyone who knows the label can sign as this key.
    #[staticmethod]
    fn insecure_from_label(label: &str) -> Self {
        PyKeypair(core::Keypair::insecure_from_label(label))
    }

    #[getter]
    fn address(&self) -> String {
        self.0.address().to_hex()
    }

    fn __repr__(&self) -> String {
        format!("Keypair(address='{}')", self.0.address())
    }
}

/// Sign a governance vote for `action_json` (e.g.
/// `{"kind": "set_fee_floor", "floor": 5}`), live through block
/// `expires_at`. Returns the vote as JSON. Simulation builds only.
#[cfg(feature = "insecure-sim")]
#[pyfunction]
fn sign_vote(voter: &PyKeypair, action_json: &str, expires_at: u64) -> PyResult<String> {
    let action: core::GovAction = parse(action_json)?;
    json(&core::GovVote::new_signed(&voter.0, action, expires_at))
}

/// One node's view of the chain: block tree, fork choice, state, mempool.
#[pyclass(name = "Chain", module = "agentnet._chain")]
struct PyChain(core::Chain);

#[pymethods]
impl PyChain {
    #[new]
    #[pyo3(signature = (validators, allocations, *, timestamp_ms=0, slot_ms=1_000, max_block_txs=500, mempool_size=10_000, fee_floor=1, min_validators=core::governance::DEFAULT_MIN_VALIDATORS, removal_window_blocks=core::governance::DEFAULT_REMOVAL_WINDOW_BLOCKS, validator_allowlist=Vec::new()))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        validators: Vec<String>,
        allocations: HashMap<String, u64>,
        timestamp_ms: u64,
        slot_ms: u64,
        max_block_txs: usize,
        mempool_size: usize,
        fee_floor: u64,
        min_validators: usize,
        removal_window_blocks: u64,
        validator_allowlist: Vec<String>,
    ) -> PyResult<Self> {
        let validators = validators
            .iter()
            .map(|v| addr(v))
            .collect::<PyResult<Vec<_>>>()?;
        let allocations = allocations
            .iter()
            .map(|(a, b)| Ok((addr(a)?, *b)))
            .collect::<PyResult<Vec<_>>>()?;
        let cfg = core::GenesisConfig {
            validators,
            allocations,
            timestamp_ms,
            slot_ms,
            max_block_txs,
            mempool_size,
            fee_floor,
            governance: core::governance::GovLimits {
                min_validators,
                removal_window_blocks,
                validator_allowlist: validator_allowlist
                    .iter()
                    .map(|v| addr(v))
                    .collect::<PyResult<Vec<_>>>()?,
            },
        };
        core::Chain::new(cfg).map(PyChain).map_err(err)
    }

    #[getter]
    fn height(&self) -> u64 {
        self.0.height()
    }

    #[getter]
    fn slot_ms(&self) -> u64 {
        self.0.slot_ms()
    }

    /// Validator that may propose on the current tip in `slot`.
    fn slot_owner(&self, slot: u64) -> String {
        self.0.slot_owner(slot).to_hex()
    }

    fn balance(&self, address: &str) -> PyResult<u64> {
        Ok(self.0.ledger().account(&addr(address)?).balance)
    }

    fn nonce(&self, address: &str) -> PyResult<u64> {
        Ok(self.0.ledger().account(&addr(address)?).nonce)
    }

    /// Sign a transfer with `sender` and add it to the mempool. Returns the
    /// transaction id. Simulation builds only.
    #[cfg(feature = "insecure-sim")]
    fn submit_transfer(
        &mut self,
        sender: &PyKeypair,
        to: &str,
        amount: u64,
        fee: u64,
        nonce: u64,
    ) -> PyResult<String> {
        let tx = core::Transaction::new_signed(&sender.0, addr(to)?, amount, fee, nonce);
        self.0
            .submit_transaction(tx)
            .map(|h| h.to_hex())
            .map_err(err)
    }

    /// Sign a governance vote with `voter` and add it to the vote pool.
    /// Returns the vote id. Simulation builds only.
    #[cfg(feature = "insecure-sim")]
    fn cast_vote(
        &mut self,
        voter: &PyKeypair,
        action_json: &str,
        expires_at: u64,
    ) -> PyResult<String> {
        let action: core::GovAction = parse(action_json)?;
        let vote = core::GovVote::new_signed(&voter.0, action, expires_at);
        self.0.submit_vote(vote).map(|h| h.to_hex()).map_err(err)
    }

    /// Produce the block for the slot `timestamp_ms` falls in, as
    /// `proposer`. Returns the block as JSON. Simulation builds only.
    #[cfg(feature = "insecure-sim")]
    fn produce_block(&mut self, proposer: &PyKeypair, timestamp_ms: u64) -> PyResult<String> {
        let block = self
            .0
            .produce_block(&proposer.0, timestamp_ms)
            .map_err(err)?;
        json(&block)
    }

    /// Add an already signed vote (JSON from `sign_vote`) to the pool.
    fn submit_vote(&mut self, vote_json: &str) -> PyResult<String> {
        let vote: core::GovVote = parse(vote_json)?;
        self.0.submit_vote(vote).map(|h| h.to_hex()).map_err(err)
    }

    /// Validate and add a block given as JSON (e.g. from a peer). Returns
    /// `"known"`, `"extended"`, `"side_chain"` or `"reorg"`.
    fn import_block(&mut self, block_json: &str) -> PyResult<String> {
        let block: core::Block = parse(block_json)?;
        let outcome = self.0.import_block(block).map_err(err)?;
        Ok(match outcome {
            core::ImportOutcome::Known => "known",
            core::ImportOutcome::Extended => "extended",
            core::ImportOutcome::Reorg { .. } => "reorg",
            core::ImportOutcome::SideChain => "side_chain",
        }
        .to_string())
    }

    /// Canonical block at `height` as JSON.
    fn block_json(&self, height: u64) -> PyResult<Option<String>> {
        self.0.block(height).map(json).transpose()
    }

    fn metrics_json(&self) -> PyResult<String> {
        json(&self.0.metrics())
    }
}

#[pymodule]
fn _chain(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyChain>()?;
    #[cfg(feature = "insecure-sim")]
    {
        m.add_class::<PyKeypair>()?;
        m.add_function(wrap_pyfunction!(sign_vote, m)?)?;
    }
    // Lets Python tell a simulation build from a production one.
    m.add("SIMULATION_BUILD", cfg!(feature = "insecure-sim"))?;
    m.add("ChainError", m.py().get_type::<ChainError>())?;
    Ok(())
}
