//! Python bindings for `chain-core`, imported as `agentnet._chain`.
//!
//! Data crosses the boundary as hex strings, ints and JSON text, which keeps
//! the binding thin: the Python side parses JSON into its own dataclasses.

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

/// An ed25519 signing key.
#[pyclass(name = "Keypair", module = "agentnet._chain", frozen)]
struct PyKeypair(core::Keypair);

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

/// A single-node chain: ledger, validator schedule and mempool.
#[pyclass(name = "Chain", module = "agentnet._chain")]
struct PyChain(core::Chain);

#[pymethods]
impl PyChain {
    #[new]
    #[pyo3(signature = (validators, allocations, *, timestamp_ms=0, max_block_txs=500, mempool_size=10_000, fee_floor=1))]
    fn new(
        validators: Vec<String>,
        allocations: HashMap<String, u64>,
        timestamp_ms: u64,
        max_block_txs: usize,
        mempool_size: usize,
        fee_floor: u64,
    ) -> PyResult<Self> {
        let validators = validators
            .iter()
            .map(|v| addr(v))
            .collect::<PyResult<Vec<_>>>()?;
        let mut allocs = allocations
            .iter()
            .map(|(a, b)| Ok((addr(a)?, *b)))
            .collect::<PyResult<Vec<_>>>()?;
        allocs.sort();
        let cfg = core::GenesisConfig {
            validators,
            allocations: allocs,
            timestamp_ms,
            max_block_txs,
            mempool_size,
            fee_floor,
            min_block_interval_ms: 0,
            proposer_timeout_ms: 0,
        };
        core::Chain::new(cfg).map(PyChain).map_err(err)
    }

    #[getter]
    fn height(&self) -> u64 {
        self.0.height()
    }

    #[getter]
    fn next_proposer(&self) -> String {
        self.0.next_proposer().to_hex()
    }

    fn balance(&self, address: &str) -> PyResult<u64> {
        Ok(self.0.ledger().account(&addr(address)?).balance)
    }

    fn nonce(&self, address: &str) -> PyResult<u64> {
        Ok(self.0.ledger().account(&addr(address)?).nonce)
    }

    /// Sign a transfer with `sender` and add it to the mempool. Returns the
    /// transaction id.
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

    /// Produce the next block as `proposer`. Returns the block as JSON.
    fn produce_block(&mut self, proposer: &PyKeypair, timestamp_ms: u64) -> PyResult<String> {
        let block = self
            .0
            .produce_block(&proposer.0, timestamp_ms)
            .map_err(err)?;
        json(&block)
    }

    /// Validate and append a block given as JSON (e.g. from a peer).
    fn import_block(&mut self, block_json: &str) -> PyResult<()> {
        let block: core::Block =
            serde_json::from_str(block_json).map_err(|e| ChainError::new_err(e.to_string()))?;
        self.0.import_block(block).map_err(err)
    }

    fn block_json(&self, height: u64) -> PyResult<Option<String>> {
        self.0.block(height).map(json).transpose()
    }

    fn metrics_json(&self) -> PyResult<String> {
        json(&self.0.metrics())
    }

    fn add_validator(&mut self, address: &str) -> PyResult<()> {
        self.0.add_validator(addr(address)?).map_err(err)
    }

    fn remove_validator(&mut self, address: &str) -> PyResult<()> {
        self.0.remove_validator(&addr(address)?).map_err(err)
    }

    fn set_fee_floor(&mut self, floor: u64) {
        self.0.set_fee_floor(floor);
    }
}

#[pymodule]
fn _chain(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyKeypair>()?;
    m.add_class::<PyChain>()?;
    m.add("ChainError", m.py().get_type::<ChainError>())?;
    Ok(())
}
