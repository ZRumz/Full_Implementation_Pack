use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::block::{merkle_root, Block, BlockHeader};
use crate::consensus::ValidatorSet;
use crate::crypto::{Address, Hash, Keypair};
use crate::error::{ChainError, Result};
use crate::mempool::Mempool;
use crate::state::Ledger;
use crate::tx::Transaction;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GenesisConfig {
    pub validators: Vec<Address>,
    pub allocations: Vec<(Address, u64)>,
    pub timestamp_ms: u64,
    pub max_block_txs: usize,
    pub mempool_size: usize,
    pub fee_floor: u64,
    /// Least time, in milliseconds, between a block's timestamp and its
    /// parent's. `0` keeps only the rule that time moves forward. Left out
    /// of the genesis commitment when `0`, so existing genesis hashes stay
    /// the same.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub min_block_interval_ms: u64,
    /// How long the scheduled proposer has, after `min_block_interval_ms`,
    /// before the next validator in the schedule may propose in its place.
    /// Each further `proposer_timeout_ms` moves the turn on by one more
    /// validator, so one silent validator no longer halts the chain. `0`
    /// keeps the strict schedule. Left out of the genesis commitment when
    /// `0`.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub proposer_timeout_ms: u64,
}

fn is_zero(v: &u64) -> bool {
    *v == 0
}

impl GenesisConfig {
    pub fn new(validators: Vec<Address>, allocations: Vec<(Address, u64)>) -> Self {
        GenesisConfig {
            validators,
            allocations,
            timestamp_ms: 0,
            max_block_txs: 500,
            mempool_size: 10_000,
            fee_floor: 1,
            min_block_interval_ms: 0,
            proposer_timeout_ms: 0,
        }
    }

    /// Hash of the configuration's canonical JSON. Allocations are sorted
    /// first so their order does not matter.
    pub fn commitment(&self) -> Hash {
        let mut canonical = self.clone();
        canonical.allocations.sort();
        let json = serde_json::to_vec(&canonical).expect("genesis config serializes");
        let mut bytes = b"agentnet/genesis/v1".to_vec();
        bytes.extend_from_slice(&json);
        Hash::digest(&bytes)
    }
}

/// A snapshot of chain health, the main input to the management agents.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainMetrics {
    pub height: u64,
    pub tip_hash: Hash,
    pub tip_timestamp_ms: u64,
    pub mempool_size: usize,
    pub mempool_capacity: usize,
    pub fee_floor: u64,
    pub max_block_txs: usize,
    pub validators: Vec<Address>,
    pub next_proposer: Address,
    pub blocks_by_proposer: BTreeMap<Address, u64>,
    /// Sent as a decimal string: JSON numbers above 2^53 lose precision in
    /// many decoders, and serde's tagged enums cannot carry `u128`.
    #[serde(with = "u128_string")]
    pub total_supply: u128,
}

/// A single-node view of the chain: blocks, state, validators and mempool.
#[derive(Debug)]
pub struct Chain {
    blocks: Vec<Block>,
    ledger: Ledger,
    validators: ValidatorSet,
    mempool: Mempool,
    max_block_txs: usize,
    min_block_interval_ms: u64,
    proposer_timeout_ms: u64,
    blocks_by_proposer: BTreeMap<Address, u64>,
    /// State before the tip was applied, so a competing block for the tip's
    /// height can replace it (see [`Chain::replace_tip`]).
    parent_state: Option<(Ledger, BTreeMap<Address, u64>)>,
}

impl Chain {
    pub fn new(mut cfg: GenesisConfig) -> Result<Self> {
        cfg.allocations.sort();
        let commitment = cfg.commitment();
        let validators = ValidatorSet::new(cfg.validators)?;
        let header = BlockHeader {
            height: 0,
            // The genesis block has no parent; this field commits to the
            // whole genesis configuration instead, so two nodes share a
            // genesis hash only if they start from identical state.
            parent: commitment,
            timestamp_ms: cfg.timestamp_ms,
            tx_root: merkle_root(&[]),
            proposer: validators.proposer_for(0),
        };
        // Genesis is fixed by configuration, so it carries no signature.
        let genesis = Block {
            header,
            txs: vec![],
            signature: vec![],
        };
        Ok(Chain {
            blocks: vec![genesis],
            ledger: Ledger::with_allocations(cfg.allocations),
            validators,
            mempool: Mempool::new(cfg.mempool_size, cfg.fee_floor),
            max_block_txs: cfg.max_block_txs,
            min_block_interval_ms: cfg.min_block_interval_ms,
            proposer_timeout_ms: cfg.proposer_timeout_ms,
            blocks_by_proposer: BTreeMap::new(),
            parent_state: None,
        })
    }

    pub fn height(&self) -> u64 {
        self.tip().header.height
    }

    /// Least time between a block and its parent, from the genesis.
    pub fn min_block_interval_ms(&self) -> u64 {
        self.min_block_interval_ms
    }

    /// Time the scheduled proposer has before the turn moves on, from the
    /// genesis. `0` means the turn never moves on.
    pub fn proposer_timeout_ms(&self) -> u64 {
        self.proposer_timeout_ms
    }

    /// How many times the turn has moved on for a block stamped `ts` on a
    /// parent stamped `parent_ts`. Round 0 is the scheduled proposer.
    pub fn round_at(&self, parent_ts: u64, ts: u64) -> u64 {
        if self.proposer_timeout_ms == 0 {
            return 0;
        }
        ts.saturating_sub(parent_ts)
            .saturating_sub(self.min_block_interval_ms)
            / self.proposer_timeout_ms
    }

    /// Who may propose the next block if it is stamped `ts`.
    pub fn proposer_at(&self, ts: u64) -> Address {
        let round = self.round_at(self.tip().header.timestamp_ms, ts);
        self.validators
            .proposer_for((self.height() + 1).wrapping_add(round))
    }

    pub fn tip(&self) -> &Block {
        self.blocks.last().expect("chain always holds genesis")
    }

    pub fn block(&self, height: u64) -> Option<&Block> {
        self.blocks.get(height as usize)
    }

    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    pub fn validators(&self) -> &ValidatorSet {
        &self.validators
    }

    pub fn mempool(&self) -> &Mempool {
        &self.mempool
    }

    pub fn next_proposer(&self) -> Address {
        self.validators.proposer_for(self.height() + 1)
    }

    pub fn submit_transaction(&mut self, tx: Transaction) -> Result<Hash> {
        self.mempool.insert(tx)
    }

    /// Build, sign and import the next block. Fails unless `kp` holds the
    /// turn for the next height at `timestamp_ms` (see [`Chain::proposer_at`]).
    pub fn produce_block(&mut self, kp: &Keypair, timestamp_ms: u64) -> Result<Block> {
        let height = self.height() + 1;
        let expected = self.proposer_at(timestamp_ms);
        if kp.address() != expected {
            return Err(ChainError::WrongProposer {
                expected: expected.to_hex(),
                got: kp.address().to_hex(),
            });
        }
        let (txs, stale) = self.mempool.select(&self.ledger, self.max_block_txs);
        for id in &stale {
            self.mempool.remove(id);
        }
        let block = Block::new_signed(kp, height, self.tip().hash(), timestamp_ms, txs);
        self.import_block(block.clone())?;
        Ok(block)
    }

    /// Validate `block` against the tip and, if it is valid, append it.
    /// State changes are all-or-nothing.
    pub fn import_block(&mut self, block: Block) -> Result<()> {
        let tip = self.tip();
        let h = &block.header;
        let expected_height = tip.header.height + 1;
        if h.height != expected_height {
            return Err(ChainError::BadHeight {
                expected: expected_height,
                got: h.height,
            });
        }
        if h.parent != tip.hash() {
            return Err(ChainError::BadParent);
        }
        if h.timestamp_ms <= tip.header.timestamp_ms {
            return Err(ChainError::BadTimestamp);
        }
        let earliest = tip
            .header
            .timestamp_ms
            .saturating_add(self.min_block_interval_ms);
        if h.timestamp_ms < earliest {
            return Err(ChainError::TooEarly {
                earliest,
                got: h.timestamp_ms,
            });
        }
        let round = self.round_at(tip.header.timestamp_ms, h.timestamp_ms);
        let expected = self.validators.proposer_for(h.height.wrapping_add(round));
        if h.proposer != expected {
            return Err(ChainError::WrongProposer {
                expected: expected.to_hex(),
                got: h.proposer.to_hex(),
            });
        }
        block.verify_signature()?;
        if block.txs.len() > self.max_block_txs {
            return Err(ChainError::BlockTooLarge {
                got: block.txs.len(),
                max: self.max_block_txs,
            });
        }
        if merkle_root(&block.txs) != h.tx_root {
            return Err(ChainError::BadTxRoot);
        }
        let mut next = self.ledger.clone();
        for tx in &block.txs {
            next.apply(tx, &h.proposer)?;
        }
        let before = std::mem::replace(&mut self.ledger, next);
        self.parent_state = Some((before, self.blocks_by_proposer.clone()));
        for tx in &block.txs {
            self.mempool.remove(&tx.id());
        }
        *self.blocks_by_proposer.entry(h.proposer).or_default() += 1;
        self.blocks.push(block);
        Ok(())
    }

    /// Whether `block` competes with the tip for its height and wins: it has
    /// the same parent and height, and either a lower round (its proposer's
    /// turn came first) or the same round and a lower hash. Every node
    /// applies the same rule, so two nodes that took different blocks for
    /// one height settle on the same one once each has seen both.
    pub fn prefers_over_tip(&self, block: &Block) -> bool {
        let n = self.blocks.len();
        if n < 2 {
            return false;
        }
        let tip = &self.blocks[n - 1];
        let parent_ts = self.blocks[n - 2].header.timestamp_ms;
        let h = &block.header;
        if h.height != tip.header.height || h.parent != tip.header.parent {
            return false;
        }
        let ours = (
            self.round_at(parent_ts, tip.header.timestamp_ms),
            tip.hash().0,
        );
        let theirs = (self.round_at(parent_ts, h.timestamp_ms), block.hash().0);
        theirs < ours
    }

    /// Replace the tip with a competing block that
    /// [`prefers_over_tip`](Chain::prefers_over_tip) picks. The block goes
    /// through the same checks as [`import_block`](Chain::import_block)
    /// against the tip's parent; on failure nothing changes. The old tip's
    /// transactions go back to the mempool. Returns the replaced block.
    pub fn replace_tip(&mut self, block: Block) -> Result<Block> {
        if !self.prefers_over_tip(&block) {
            return Err(ChainError::NotPreferred);
        }
        let Some((ledger, by_proposer)) = self.parent_state.clone() else {
            return Err(ChainError::NotPreferred);
        };
        let saved = (
            self.ledger.clone(),
            self.blocks_by_proposer.clone(),
            self.parent_state.clone(),
        );
        let old = self.blocks.pop().expect("tip above genesis");
        self.ledger = ledger;
        self.blocks_by_proposer = by_proposer;
        match self.import_block(block) {
            Ok(()) => {
                for tx in &old.txs {
                    let _ = self.mempool.insert(tx.clone());
                }
                Ok(old)
            }
            Err(e) => {
                self.blocks.push(old);
                (self.ledger, self.blocks_by_proposer, self.parent_state) = saved;
                Err(e)
            }
        }
    }

    // --- governance operations, invoked by approved agent actions ---

    pub fn add_validator(&mut self, addr: Address) -> Result<()> {
        self.validators.add(addr)
    }

    pub fn remove_validator(&mut self, addr: &Address) -> Result<()> {
        self.validators.remove(addr)
    }

    pub fn set_fee_floor(&mut self, floor: u64) {
        self.mempool.set_fee_floor(floor);
    }

    pub fn metrics(&self) -> ChainMetrics {
        let tip = self.tip();
        ChainMetrics {
            height: tip.header.height,
            tip_hash: tip.hash(),
            tip_timestamp_ms: tip.header.timestamp_ms,
            mempool_size: self.mempool.len(),
            mempool_capacity: self.mempool.capacity(),
            fee_floor: self.mempool.fee_floor(),
            max_block_txs: self.max_block_txs,
            validators: self.validators.members().to_vec(),
            next_proposer: self.next_proposer(),
            blocks_by_proposer: self.blocks_by_proposer.clone(),
            total_supply: self.ledger.total_supply(),
        }
    }
}

mod u128_string {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(v: &u128, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&v.to_string())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<u128, D::Error> {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Net {
        chain: Chain,
        vals: Vec<Keypair>,
        alice: Keypair,
        bob: Address,
    }

    fn net() -> Net {
        let vals: Vec<Keypair> = ["v0", "v1", "v2"]
            .iter()
            .map(|l| Keypair::insecure_from_label(l))
            .collect();
        let alice = Keypair::insecure_from_label("alice");
        let bob = Keypair::insecure_from_label("bob").address();
        let cfg = GenesisConfig::new(
            vals.iter().map(|k| k.address()).collect(),
            vec![(alice.address(), 1_000)],
        );
        Net {
            chain: Chain::new(cfg).unwrap(),
            vals,
            alice,
            bob,
        }
    }

    #[test]
    fn produces_blocks_in_schedule_and_applies_txs() {
        let mut n = net();
        n.chain
            .submit_transaction(Transaction::new_signed(&n.alice, n.bob, 100, 5, 0))
            .unwrap();
        // height 1 belongs to v1
        assert!(n.chain.produce_block(&n.vals[0], 1).is_err());
        let b = n.chain.produce_block(&n.vals[1], 1).unwrap();
        assert_eq!(b.txs.len(), 1);
        assert_eq!(n.chain.ledger().account(&n.bob).balance, 100);
        assert_eq!(n.chain.ledger().account(&n.vals[1].address()).balance, 5);
        assert!(n.chain.mempool().is_empty());
        assert_eq!(n.chain.metrics().total_supply, 1_000);
        n.chain.produce_block(&n.vals[2], 2).unwrap();
        n.chain.produce_block(&n.vals[0], 3).unwrap();
        assert_eq!(n.chain.height(), 3);
    }

    #[test]
    fn import_rejects_bad_blocks() {
        let mut n = net();
        let parent = n.chain.tip().hash();
        let wrong = Block::new_signed(&n.vals[0], 1, parent, 1, vec![]);
        assert!(matches!(
            n.chain.import_block(wrong),
            Err(ChainError::WrongProposer { .. })
        ));
        let stale_ts = Block::new_signed(&n.vals[1], 1, parent, 0, vec![]);
        assert_eq!(
            n.chain.import_block(stale_ts),
            Err(ChainError::BadTimestamp)
        );
        let bad_parent = Block::new_signed(&n.vals[1], 1, Hash::ZERO, 1, vec![]);
        assert_eq!(n.chain.import_block(bad_parent), Err(ChainError::BadParent));
        let mut forged = Block::new_signed(&n.vals[1], 1, parent, 1, vec![]);
        forged
            .txs
            .push(Transaction::new_signed(&n.alice, n.bob, 1, 1, 0));
        assert_eq!(n.chain.import_block(forged), Err(ChainError::BadTxRoot));
        assert_eq!(n.chain.height(), 0);
    }

    #[test]
    fn blocks_closer_than_the_genesis_interval_are_refused() {
        let vals: Vec<Keypair> = ["v0", "v1"]
            .iter()
            .map(|l| Keypair::insecure_from_label(l))
            .collect();
        let mut cfg = GenesisConfig::new(vals.iter().map(|k| k.address()).collect(), vec![]);
        cfg.timestamp_ms = 10_000;
        cfg.min_block_interval_ms = 1_000;
        let mut chain = Chain::new(cfg).unwrap();
        let parent = chain.tip().hash();
        let early = Block::new_signed(&vals[1], 1, parent, 10_999, vec![]);
        assert_eq!(
            chain.import_block(early),
            Err(ChainError::TooEarly {
                earliest: 11_000,
                got: 10_999
            })
        );
        assert!(chain.produce_block(&vals[1], 10_500).is_err());
        chain.produce_block(&vals[1], 11_000).unwrap();
        assert_eq!(chain.height(), 1);
    }

    fn timed_net(interval: u64, timeout: u64) -> Net {
        let mut n = net();
        let mut cfg = GenesisConfig::new(
            n.vals.iter().map(|k| k.address()).collect(),
            vec![(n.alice.address(), 1_000)],
        );
        cfg.timestamp_ms = 10_000;
        cfg.min_block_interval_ms = interval;
        cfg.proposer_timeout_ms = timeout;
        n.chain = Chain::new(cfg).unwrap();
        n
    }

    #[test]
    fn turn_moves_on_when_the_proposer_is_silent() {
        // interval 1 s, timeout 3 s; height 1 belongs to v1
        let mut n = timed_net(1_000, 3_000);
        assert_eq!(n.chain.proposer_at(11_000), n.vals[1].address());
        assert_eq!(n.chain.proposer_at(13_999), n.vals[1].address());
        // after the timeout the turn moves to v2, then v0
        assert_eq!(n.chain.proposer_at(14_000), n.vals[2].address());
        assert_eq!(n.chain.proposer_at(17_000), n.vals[0].address());
        // v2 may not take round 0
        let parent = n.chain.tip().hash();
        let early = Block::new_signed(&n.vals[2], 1, parent, 13_000, vec![]);
        assert!(matches!(
            n.chain.import_block(early),
            Err(ChainError::WrongProposer { .. })
        ));
        n.chain.produce_block(&n.vals[2], 14_000).unwrap();
        // the schedule goes on from the new height: height 2 belongs to v2
        assert_eq!(n.chain.proposer_at(15_000), n.vals[2].address());
        // a zero timeout keeps the strict schedule
        let strict = timed_net(1_000, 0);
        assert_eq!(strict.chain.proposer_at(99_000), strict.vals[1].address());
    }

    #[test]
    fn a_block_from_an_earlier_round_replaces_the_tip() {
        let mut n = timed_net(1_000, 3_000);
        let parent = n.chain.tip().hash();
        n.chain
            .submit_transaction(Transaction::new_signed(&n.alice, n.bob, 10, 1, 0))
            .unwrap();
        // v1 was slow: v2 took round 1 first, with the transfer in it
        let late = n.chain.produce_block(&n.vals[2], 14_000).unwrap();
        assert_eq!(late.txs.len(), 1);
        assert_eq!(n.chain.ledger().account(&n.bob).balance, 10);
        // v1's round-0 block for the same height arrives afterwards and wins
        let due = Block::new_signed(&n.vals[1], 1, parent, 11_000, vec![]);
        assert!(n.chain.prefers_over_tip(&due));
        let old = n.chain.replace_tip(due.clone()).unwrap();
        assert_eq!(old.hash(), late.hash());
        assert_eq!(n.chain.tip().hash(), due.hash());
        // the transfer is undone and back in the mempool
        assert_eq!(n.chain.ledger().account(&n.bob).balance, 0);
        assert_eq!(n.chain.mempool().len(), 1);
        assert_eq!(
            n.chain
                .metrics()
                .blocks_by_proposer
                .get(&n.vals[2].address()),
            None
        );
        // the loser can not take the tip back
        assert!(!n.chain.prefers_over_tip(&late));
        assert_eq!(n.chain.replace_tip(late), Err(ChainError::NotPreferred));
        // an invalid competitor changes nothing
        let bad = Block::new_signed(&n.vals[0], 1, parent, 10_500, vec![]);
        assert!(n.chain.replace_tip(bad).is_err());
        assert_eq!(n.chain.tip().hash(), due.hash());
    }

    #[test]
    fn invalid_tx_in_block_leaves_state_untouched() {
        let mut n = net();
        let ok = Transaction::new_signed(&n.alice, n.bob, 10, 1, 0);
        let overspend = Transaction::new_signed(&n.alice, n.bob, 10_000, 1, 1);
        let b = Block::new_signed(&n.vals[1], 1, n.chain.tip().hash(), 1, vec![ok, overspend]);
        assert!(n.chain.import_block(b).is_err());
        assert_eq!(n.chain.ledger().account(&n.alice.address()).balance, 1_000);
    }

    #[test]
    fn genesis_hash_commits_to_the_whole_config() {
        let v = Keypair::insecure_from_label("v").address();
        let a = Keypair::insecure_from_label("a").address();
        let b = Keypair::insecure_from_label("b").address();
        let hash = |cfg: GenesisConfig| Chain::new(cfg).unwrap().tip().hash();
        let base = GenesisConfig::new(vec![v], vec![(a, 1), (b, 2)]);
        let reordered = GenesisConfig::new(vec![v], vec![(b, 2), (a, 1)]);
        let changed = GenesisConfig::new(vec![v], vec![(a, 1), (b, 3)]);
        assert_eq!(hash(base.clone()), hash(reordered));
        assert_ne!(hash(base.clone()), hash(changed));
        let mut bigger_blocks = base.clone();
        bigger_blocks.max_block_txs += 1;
        assert_ne!(hash(base.clone()), hash(bigger_blocks));
        let mut spaced = base.clone();
        spaced.min_block_interval_ms = 1_000;
        assert_ne!(hash(base.clone()), hash(spaced));
        // a zero interval is left out, so older genesis hashes stay the same
        let json = serde_json::to_string(&base).unwrap();
        assert!(!json.contains("min_block_interval_ms"));
        let back: GenesisConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(hash(back), hash(base.clone()));
        let mut timed = base.clone();
        timed.proposer_timeout_ms = 3_000;
        assert_ne!(hash(base.clone()), hash(timed));
    }

    #[test]
    fn metrics_json_round_trip() {
        let n = net();
        let m = n.chain.metrics();
        let json = serde_json::to_string(&m).unwrap();
        assert!(json.contains(r#""total_supply":"1000""#));
        assert_eq!(serde_json::from_str::<ChainMetrics>(&json).unwrap(), m);
    }

    #[test]
    fn governance_changes_schedule() {
        let mut n = net();
        n.chain.remove_validator(&n.vals[1].address()).unwrap();
        // set is now [v0, v2]; height 1 -> v2
        assert_eq!(n.chain.next_proposer(), n.vals[2].address());
        n.chain.produce_block(&n.vals[2], 1).unwrap();
        n.chain.set_fee_floor(50);
        assert!(n
            .chain
            .submit_transaction(Transaction::new_signed(&n.alice, n.bob, 1, 1, 0))
            .is_err());
        assert_eq!(n.chain.metrics().fee_floor, 50);
    }
}
