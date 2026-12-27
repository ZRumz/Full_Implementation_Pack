use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::block::{gov_root, tx_root, Block, BlockHeader, BlockTemplate};
use crate::consensus::ValidatorSet;
use crate::crypto::{Address, Hash, Keypair};
use crate::error::{ChainError, Result};
use crate::governance::{
    check_vote, votes_needed, GovAction, GovEvent, GovRules, GovVote, Governance, MAX_BLOCK_VOTES,
};
use crate::mempool::{Mempool, MAX_NONCE_AHEAD};
use crate::state::Ledger;
use crate::tx::Transaction;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GenesisConfig {
    pub validators: Vec<Address>,
    pub allocations: Vec<(Address, u64)>,
    pub timestamp_ms: u64,
    /// Length of one proposer slot. Part of consensus: every node must use
    /// the same value.
    pub slot_ms: u64,
    pub max_block_txs: usize,
    pub mempool_size: usize,
    pub fee_floor: u64,
    /// Limits every governance enactment must respect.
    pub gov_rules: GovRules,
}

impl GenesisConfig {
    pub fn new(validators: Vec<Address>, allocations: Vec<(Address, u64)>) -> Self {
        GenesisConfig {
            validators,
            allocations,
            timestamp_ms: 0,
            slot_ms: 1_000,
            max_block_txs: 500,
            mempool_size: 10_000,
            fee_floor: 1,
            gov_rules: GovRules::default(),
        }
    }

    /// Hash of the configuration's canonical JSON. Allocations are sorted
    /// first so their order does not matter.
    pub fn commitment(&self) -> Hash {
        let mut canonical = self.clone();
        canonical.allocations.sort();
        canonical.gov_rules.validator_allowlist.sort();
        canonical.gov_rules.validator_allowlist.dedup();
        let json = serde_json::to_vec(&canonical).expect("genesis config serializes");
        let mut bytes = b"agentnet/genesis/v2".to_vec();
        bytes.extend_from_slice(&json);
        Hash::digest(&bytes)
    }
}

/// Everything consensus decides, as of the end of one block. Each block in
/// the tree keeps its own post-state, so a block on any branch can be
/// checked against its parent and a reorg is a pointer switch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainState {
    pub ledger: Ledger,
    pub validators: ValidatorSet,
    pub fee_floor: u64,
    pub governance: Governance,
    /// Slots each validator has missed since it last produced a block.
    pub missed_in_a_row: BTreeMap<Address, u64>,
    pub blocks_by_proposer: BTreeMap<Address, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingProposal {
    pub action: GovAction,
    /// Validators with a live vote for it.
    pub voters: Vec<Address>,
    pub votes_needed: usize,
}

/// A snapshot of chain health, the main input to the management agents.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainMetrics {
    pub height: u64,
    pub tip_hash: Hash,
    pub tip_slot: u64,
    pub tip_timestamp_ms: u64,
    pub slot_ms: u64,
    pub mempool_size: usize,
    pub mempool_capacity: usize,
    pub pending_votes: usize,
    pub fee_floor: u64,
    pub max_block_txs: usize,
    pub validators: Vec<Address>,
    pub blocks_by_proposer: BTreeMap<Address, u64>,
    pub missed_in_a_row: BTreeMap<Address, u64>,
    pub pending_proposals: Vec<PendingProposal>,
    pub governance_events: Vec<GovEvent>,
    /// Sent as a decimal string: JSON numbers above 2^53 lose precision in
    /// many decoders, and serde's tagged enums cannot carry `u128`.
    #[serde(with = "u128_string")]
    pub total_supply: u128,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportOutcome {
    /// Already in the tree.
    Known,
    /// The block extends the canonical tip.
    Extended,
    /// The block made another branch canonical; `depth` canonical blocks
    /// were rolled back.
    Reorg { depth: u64 },
    /// Valid, but on a branch that is not (yet) the best.
    SideChain,
}

impl ImportOutcome {
    pub fn changed_tip(&self) -> bool {
        matches!(self, ImportOutcome::Extended | ImportOutcome::Reorg { .. })
    }
}

struct Entry {
    block: Block,
    state: Arc<ChainState>,
}

/// One node's view of the chain: a tree of valid blocks, the canonical
/// branch chosen by fork choice, and the mempool.
///
/// Fork choice: the branch with the most blocks wins; on a tie, the tip with
/// the earlier slot, then the lower hash. Every node ranks branches the same
/// way, so nodes that have seen the same blocks agree on the tip.
pub struct Chain {
    entries: HashMap<Hash, Entry>,
    /// Canonical branch, genesis first.
    canonical: Vec<Hash>,
    mempool: Mempool,
    slot_ms: u64,
    max_block_txs: usize,
    rules: GovRules,
}

impl std::fmt::Debug for Chain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Chain")
            .field("height", &self.height())
            .field("tip", &self.tip().hash())
            .field("known_blocks", &self.entries.len())
            .finish()
    }
}

impl Chain {
    pub fn new(mut cfg: GenesisConfig) -> Result<Self> {
        if cfg.slot_ms == 0 {
            return Err(ChainError::ZeroSlot);
        }
        cfg.gov_rules.validate()?;
        cfg.gov_rules.validator_allowlist.sort();
        cfg.gov_rules.validator_allowlist.dedup();
        let rules = cfg.gov_rules.clone();
        cfg.allocations.sort();
        let commitment = cfg.commitment();
        let validators = ValidatorSet::new(cfg.validators)?;
        let slot = cfg.timestamp_ms / cfg.slot_ms;
        let header = BlockHeader {
            height: 0,
            // The genesis block has no parent; this field commits to the
            // whole genesis configuration instead, so two nodes share a
            // genesis hash only if they start from identical state.
            parent: commitment,
            slot,
            timestamp_ms: cfg.timestamp_ms,
            tx_root: Hash::ZERO,
            gov_root: Hash::ZERO,
            proposer: validators.proposer_for(slot),
        };
        // Genesis is fixed by configuration, so it carries no signature.
        let genesis = Block {
            header,
            txs: vec![],
            votes: vec![],
            signature: vec![],
        };
        let state = ChainState {
            ledger: Ledger::with_allocations(cfg.allocations),
            validators,
            fee_floor: cfg.fee_floor,
            governance: Governance::default(),
            missed_in_a_row: BTreeMap::new(),
            blocks_by_proposer: BTreeMap::new(),
        };
        let hash = genesis.hash();
        let mut entries = HashMap::new();
        entries.insert(
            hash,
            Entry {
                block: genesis,
                state: Arc::new(state),
            },
        );
        Ok(Chain {
            entries,
            canonical: vec![hash],
            mempool: Mempool::new(cfg.mempool_size),
            slot_ms: cfg.slot_ms,
            max_block_txs: cfg.max_block_txs,
            rules,
        })
    }

    fn tip_entry(&self) -> &Entry {
        &self.entries[self.canonical.last().expect("chain always holds genesis")]
    }

    pub fn height(&self) -> u64 {
        (self.canonical.len() - 1) as u64
    }

    pub fn tip(&self) -> &Block {
        &self.tip_entry().block
    }

    pub fn genesis_hash(&self) -> Hash {
        self.canonical[0]
    }

    /// Canonical block at `height`.
    pub fn block(&self, height: u64) -> Option<&Block> {
        let hash = self.canonical.get(height as usize)?;
        Some(&self.entries[hash].block)
    }

    pub fn contains(&self, hash: &Hash) -> bool {
        self.entries.contains_key(hash)
    }

    /// State at the canonical tip.
    pub fn state(&self) -> &ChainState {
        &self.tip_entry().state
    }

    pub fn ledger(&self) -> &Ledger {
        &self.state().ledger
    }

    pub fn validators(&self) -> &ValidatorSet {
        &self.state().validators
    }

    pub fn mempool(&self) -> &Mempool {
        &self.mempool
    }

    pub fn slot_ms(&self) -> u64 {
        self.slot_ms
    }

    pub fn slot_at(&self, timestamp_ms: u64) -> u64 {
        timestamp_ms / self.slot_ms
    }

    /// Who may propose on top of the canonical tip in `slot`.
    pub fn slot_owner(&self, slot: u64) -> Address {
        self.validators().proposer_for(slot)
    }

    /// Admit a transaction to the pool. Refuses a nonce that is already used
    /// and one too far ahead to apply soon; signature, fee and pool limits are
    /// checked by the mempool.
    pub fn submit_transaction(&mut self, tx: Transaction) -> Result<Hash> {
        let (expected, floor) = {
            let s = self.state();
            (s.ledger.account(&tx.from).nonce, s.fee_floor)
        };
        if tx.nonce < expected {
            return Err(ChainError::BadNonce {
                expected,
                got: tx.nonce,
            });
        }
        if tx.nonce - expected >= MAX_NONCE_AHEAD {
            return Err(ChainError::NonceTooFar {
                expected,
                got: tx.nonce,
                max_ahead: MAX_NONCE_AHEAD,
            });
        }
        self.mempool.insert(tx, floor)
    }

    /// Add a vote to the pool if it could go into the next block: signed
    /// by a current validator, live, within the TTL limit, and not already
    /// recorded on chain.
    pub fn submit_vote(&mut self, vote: GovVote) -> Result<Hash> {
        let s = self.state();
        check_vote(&vote, &s.validators, self.height() + 1)?;
        if s.governance
            .has_vote(&vote.action, &vote.voter, vote.expires_at)
        {
            return Err(ChainError::DuplicateVote);
        }
        self.mempool.insert_vote(vote)
    }

    /// Build, sign and import a block on the canonical tip for the slot that
    /// `timestamp_ms` falls in. Fails unless `kp` owns that slot and the
    /// slot comes after the tip's.
    pub fn produce_block(&mut self, kp: &Keypair, timestamp_ms: u64) -> Result<Block> {
        let slot = self.slot_at(timestamp_ms);
        let tip = self.tip_entry();
        if slot <= tip.block.header.slot {
            return Err(ChainError::BadSlot { slot });
        }
        let expected = tip.state.validators.proposer_for(slot);
        if kp.address() != expected {
            return Err(ChainError::WrongProposer {
                expected: expected.to_hex(),
                got: kp.address().to_hex(),
            });
        }
        let height = tip.block.header.height + 1;
        let parent = tip.block.hash();
        let (txs, stale) = self.mempool.select(&tip.state.ledger, self.max_block_txs);
        let (votes, stale_votes) = self.mempool.select_votes(
            &tip.state.governance,
            &tip.state.validators,
            height,
            MAX_BLOCK_VOTES,
        );
        for id in &stale {
            self.mempool.remove(id);
        }
        for id in &stale_votes {
            self.mempool.remove_vote(id);
        }
        let block = Block::new_signed(
            kp,
            BlockTemplate {
                height,
                parent,
                slot,
                timestamp_ms,
                txs,
                votes,
            },
        );
        self.import_block(block.clone())?;
        Ok(block)
    }

    /// Validate `block` against its parent's state and add it to the tree,
    /// switching the canonical branch if fork choice prefers it.
    pub fn import_block(&mut self, block: Block) -> Result<ImportOutcome> {
        let hash = block.hash();
        if self.entries.contains_key(&hash) {
            return Ok(ImportOutcome::Known);
        }
        let parent = self
            .entries
            .get(&block.header.parent)
            .ok_or(ChainError::UnknownParent)?;
        let state = self.apply_block(parent, &block)?;
        let old_tip = self.tip().header.clone();
        let new_header = block.header.clone();
        self.entries.insert(
            hash,
            Entry {
                block,
                state: Arc::new(state),
            },
        );
        if !better(&new_header, &hash, &old_tip, &old_tip.hash()) {
            return Ok(ImportOutcome::SideChain);
        }
        if new_header.parent == old_tip.hash() {
            self.canonical.push(hash);
            self.prune_mempool_for(&[hash]);
            return Ok(ImportOutcome::Extended);
        }
        Ok(ImportOutcome::Reorg {
            depth: self.switch_to(hash),
        })
    }

    /// All the block rules. Returns the post-state; touches nothing.
    fn apply_block(&self, parent: &Entry, block: &Block) -> Result<ChainState> {
        let h = &block.header;
        let p = &parent.block.header;
        let pstate = &parent.state;
        if h.height != p.height + 1 {
            return Err(ChainError::BadHeight {
                expected: p.height + 1,
                got: h.height,
            });
        }
        if h.slot != h.timestamp_ms / self.slot_ms || h.slot <= p.slot {
            return Err(ChainError::BadSlot { slot: h.slot });
        }
        let expected = pstate.validators.proposer_for(h.slot);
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
        if tx_root(&block.txs) != h.tx_root {
            return Err(ChainError::BadTxRoot);
        }
        if gov_root(&block.votes) != h.gov_root {
            return Err(ChainError::BadGovRoot);
        }

        let mut s = (**pstate).clone();
        for tx in &block.txs {
            s.ledger.apply(tx, &h.proposer)?;
        }
        // Liveness bookkeeping uses the schedule the skipped slots ran on.
        // Only the last round of skipped slots counts, so one block adds at
        // most one miss per validator: after a gap in which the whole
        // network was down (or the long gap after genesis), nobody looks
        // like a serial absentee.
        let round = pstate.validators.len() as u64;
        let first_counted = (p.slot + 1).max(h.slot.saturating_sub(round));
        for (v, missed) in pstate.validators.slots_owned(first_counted, h.slot - 1) {
            if missed > 0 {
                *s.missed_in_a_row.entry(v).or_default() += missed;
            }
        }
        s.missed_in_a_row.insert(h.proposer, 0);
        *s.blocks_by_proposer.entry(h.proposer).or_default() += 1;
        // Governance last: changes apply from the next block on.
        s.governance
            .record_votes(&block.votes, &pstate.validators, h.height)?;
        s.governance
            .enact(h.height, &mut s.validators, &mut s.fee_floor, &self.rules);
        let current = s.validators.clone();
        s.missed_in_a_row.retain(|v, _| current.contains(v));
        Ok(s)
    }

    /// Make the branch ending at `new_tip` canonical. Returns how many
    /// canonical blocks were rolled back.
    fn switch_to(&mut self, new_tip: Hash) -> u64 {
        let mut branch = vec![new_tip];
        let mut cur = new_tip;
        loop {
            let parent = self.entries[&cur].block.header.parent;
            let height = self.entries[&cur].block.header.height;
            if height == 0 {
                break;
            }
            if self.canonical.get((height - 1) as usize) == Some(&parent) {
                break;
            }
            branch.push(parent);
            cur = parent;
        }
        branch.reverse();
        let fork_height = self.entries[&branch[0]].block.header.height;
        let rolled_back: Vec<Hash> = self.canonical.drain(fork_height as usize..).collect();
        // Return what the dropped blocks carried to the pool, then remove
        // what the new branch carries.
        let floor = self.entries[&new_tip].state.fee_floor;
        for h in &rolled_back {
            let b = &self.entries[h].block;
            let (txs, votes) = (b.txs.clone(), b.votes.clone());
            for tx in txs {
                let _ = self.mempool.insert(tx, floor);
            }
            for v in votes {
                let _ = self.mempool.insert_vote(v);
            }
        }
        self.canonical.extend(branch.iter().copied());
        self.prune_mempool_for(&branch);
        rolled_back.len() as u64
    }

    fn prune_mempool_for(&mut self, blocks: &[Hash]) {
        for h in blocks {
            let b = &self.entries[h].block;
            let tx_ids: Vec<Hash> = b.txs.iter().map(|t| t.id()).collect();
            let vote_ids: Vec<Hash> = b.votes.iter().map(|v| v.id()).collect();
            for id in tx_ids {
                self.mempool.remove(&id);
            }
            for id in vote_ids {
                self.mempool.remove_vote(&id);
            }
        }
    }

    pub fn metrics(&self) -> ChainMetrics {
        let tip = self.tip();
        let s = self.state();
        let needed = votes_needed(s.validators.len());
        let height = tip.header.height;
        ChainMetrics {
            height,
            tip_hash: tip.hash(),
            tip_slot: tip.header.slot,
            tip_timestamp_ms: tip.header.timestamp_ms,
            slot_ms: self.slot_ms,
            mempool_size: self.mempool.len(),
            mempool_capacity: self.mempool.capacity(),
            pending_votes: self.mempool.vote_count(),
            fee_floor: s.fee_floor,
            max_block_txs: self.max_block_txs,
            validators: s.validators.members().to_vec(),
            blocks_by_proposer: s.blocks_by_proposer.clone(),
            missed_in_a_row: s.missed_in_a_row.clone(),
            pending_proposals: s
                .governance
                .pending()
                .map(|p| PendingProposal {
                    action: p.action.clone(),
                    voters: p
                        .votes
                        .iter()
                        .filter(|(v, exp)| **exp > height && s.validators.contains(v))
                        .map(|(v, _)| *v)
                        .collect(),
                    votes_needed: needed,
                })
                .collect(),
            governance_events: s.governance.events().to_vec(),
            total_supply: s.ledger.total_supply(),
        }
    }
}

/// Fork choice: more blocks wins, then the earlier slot, then the lower hash.
fn better(a: &BlockHeader, a_hash: &Hash, b: &BlockHeader, b_hash: &Hash) -> bool {
    (
        a.height,
        std::cmp::Reverse(a.slot),
        std::cmp::Reverse(*a_hash),
    ) > (
        b.height,
        std::cmp::Reverse(b.slot),
        std::cmp::Reverse(*b_hash),
    )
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

    const SLOT: u64 = 1_000;

    struct Net {
        chain: Chain,
        vals: Vec<Keypair>,
        alice: Keypair,
        bob: Address,
    }

    fn net_with(n: usize) -> Net {
        let vals: Vec<Keypair> = (0..n)
            .map(|i| Keypair::insecure_from_label(&format!("v{i}")))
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

    fn net() -> Net {
        net_with(3)
    }

    impl Net {
        /// Produce in `slot` with whichever validator owns it.
        fn produce(&mut self, slot: u64) -> Block {
            let owner = self.chain.slot_owner(slot);
            let kp = self.vals.iter().find(|k| k.address() == owner).unwrap();
            self.chain.produce_block(kp, slot * SLOT).unwrap()
        }

        /// A fresh copy of the key behind `addr`, so it can be used while
        /// the chain is borrowed mutably.
        fn kp(&self, addr: Address) -> Keypair {
            let i = self.vals.iter().position(|k| k.address() == addr).unwrap();
            Keypair::insecure_from_label(&format!("v{i}"))
        }
    }

    fn template(parent: &Block, slot: u64) -> BlockTemplate {
        BlockTemplate {
            height: parent.header.height + 1,
            parent: parent.hash(),
            slot,
            timestamp_ms: slot * SLOT,
            txs: vec![],
            votes: vec![],
        }
    }

    #[test]
    fn produces_blocks_in_slots_and_applies_txs() {
        let mut n = net();
        n.chain
            .submit_transaction(Transaction::new_signed(&n.alice, n.bob, 100, 5, 0))
            .unwrap();
        let owner1 = n.chain.slot_owner(1);
        let not_owner = n.vals.iter().find(|k| k.address() != owner1).unwrap();
        assert!(matches!(
            n.chain.produce_block(not_owner, SLOT),
            Err(ChainError::WrongProposer { .. })
        ));
        let b = n.produce(1);
        assert_eq!(b.txs.len(), 1);
        assert_eq!(n.chain.ledger().account(&n.bob).balance, 100);
        assert_eq!(n.chain.ledger().account(&owner1).balance, 5);
        assert!(n.chain.mempool().is_empty());
        assert_eq!(n.chain.metrics().total_supply, 1_000);
        // same slot again is refused
        let kp = &n.kp(owner1);
        assert!(matches!(
            n.chain.produce_block(kp, SLOT + 10),
            Err(ChainError::BadSlot { .. })
        ));
    }

    #[test]
    fn skipped_slots_are_counted_and_reset() {
        let mut n = net();
        n.produce(1);
        // slots 2 and 3 are skipped; slot 4 owner produces
        n.produce(4);
        let m = n.chain.metrics();
        assert_eq!(m.height, 2);
        assert_eq!(m.missed_in_a_row[&n.chain.slot_owner(2)], 1);
        assert_eq!(m.missed_in_a_row[&n.chain.slot_owner(3)], 1);
        assert_eq!(m.missed_in_a_row[&n.chain.slot_owner(4)], 0);
        n.produce(5); // owner of slot 2 (5 % 3 == 2) produces again
        assert_eq!(n.chain.metrics().missed_in_a_row[&n.chain.slot_owner(5)], 0);
    }

    #[test]
    fn a_long_gap_counts_one_miss_per_validator() {
        let mut n = net();
        n.produce(1_000_000);
        let m = n.chain.metrics();
        let owner = n.chain.slot_owner(1_000_000);
        for v in &m.validators {
            let want = if *v == owner { 0 } else { 1 };
            assert_eq!(m.missed_in_a_row[v], want);
        }
    }

    #[test]
    fn import_rejects_bad_blocks() {
        let mut n = net();
        let genesis = n.chain.tip().clone();
        let owner = n.chain.slot_owner(1);
        let wrong = n.vals.iter().find(|k| k.address() != owner).unwrap();
        let b = Block::new_signed(wrong, template(&genesis, 1));
        assert!(matches!(
            n.chain.import_block(b),
            Err(ChainError::WrongProposer { .. })
        ));

        let kp = &n.kp(owner);
        let mut t = template(&genesis, 1);
        t.timestamp_ms = 2 * SLOT; // slot does not match timestamp
        assert!(matches!(
            n.chain.import_block(Block::new_signed(kp, t)),
            Err(ChainError::BadSlot { .. })
        ));
        let mut t = template(&genesis, 1);
        t.parent = Hash::ZERO;
        assert_eq!(
            n.chain.import_block(Block::new_signed(kp, t)),
            Err(ChainError::UnknownParent)
        );
        let mut forged = Block::new_signed(kp, template(&genesis, 1));
        forged
            .txs
            .push(Transaction::new_signed(&n.alice, n.bob, 1, 1, 0));
        assert_eq!(n.chain.import_block(forged), Err(ChainError::BadTxRoot));
        let mut forged = Block::new_signed(kp, template(&genesis, 1));
        forged.votes.push(GovVote::new_signed(
            kp,
            GovAction::SetFeeFloor { floor: 2 },
            5,
        ));
        assert_eq!(n.chain.import_block(forged), Err(ChainError::BadGovRoot));
        assert_eq!(n.chain.height(), 0);
    }

    #[test]
    fn invalid_tx_in_block_leaves_state_untouched() {
        let mut n = net();
        let ok = Transaction::new_signed(&n.alice, n.bob, 10, 1, 0);
        let overspend = Transaction::new_signed(&n.alice, n.bob, 10_000, 1, 1);
        let genesis = n.chain.tip().clone();
        let kp = &n.kp(n.chain.slot_owner(1));
        let mut t = template(&genesis, 1);
        t.txs = vec![ok, overspend];
        assert!(n.chain.import_block(Block::new_signed(kp, t)).is_err());
        assert_eq!(n.chain.ledger().account(&n.alice.address()).balance, 1_000);
    }

    #[test]
    fn fork_choice_prefers_longer_then_earlier_and_reorgs() {
        let mut a = net();
        let mut b = net();
        // a: slots 1, 2 ; b: slots 1, 3, 4 (a longer branch from the same root)
        let a1 = a.produce(1);
        let a2 = a.produce(2);
        b.chain.import_block(a1.clone()).unwrap();
        let b3 = b.produce(3);
        let b4 = b.produce(4);
        assert_eq!(a.chain.import_block(b3).unwrap(), ImportOutcome::SideChain);
        assert_eq!(a.chain.tip().hash(), a2.hash());
        assert_eq!(
            a.chain.import_block(b4.clone()).unwrap(),
            ImportOutcome::Reorg { depth: 1 }
        );
        assert_eq!(a.chain.tip().hash(), b4.hash());
        assert_eq!(a.chain.block(2).unwrap().header.slot, 3);
        // the tie: same height, earlier slot wins
        b.chain.import_block(a2.clone()).unwrap();
        assert_eq!(b.chain.tip().hash(), b4.hash());
    }

    #[test]
    fn reorg_returns_dropped_transactions_to_the_pool() {
        let mut a = net();
        let mut b = net();
        a.chain
            .submit_transaction(Transaction::new_signed(&a.alice, a.bob, 10, 1, 0))
            .unwrap();
        let a1 = a.produce(1);
        assert_eq!(a1.txs.len(), 1);
        assert!(a.chain.mempool().is_empty());
        b.produce(2);
        b.produce(3);
        for h in 1..=2 {
            a.chain
                .import_block(b.chain.block(h).unwrap().clone())
                .unwrap();
        }
        assert_eq!(a.chain.height(), 2);
        assert_eq!(a.chain.ledger().account(&a.bob).balance, 0);
        assert_eq!(a.chain.mempool().len(), 1, "tx is back in the pool");
        let kp = &a.kp(a.chain.slot_owner(4));
        let b4 = a.chain.produce_block(kp, 4 * SLOT).unwrap();
        assert_eq!(b4.txs.len(), 1);
        assert_eq!(a.chain.ledger().account(&a.bob).balance, 10);
    }

    #[test]
    fn governance_vote_removes_an_offline_validator() {
        let mut n = net_with(5);
        let victim = n.chain.slot_owner(2);
        // the victim misses its slots; the others keep producing
        let mut slot = 1;
        while n.chain.height() < 8 {
            if n.chain.slot_owner(slot) != victim {
                n.produce(slot);
            }
            slot += 1;
        }
        assert!(n.chain.metrics().missed_in_a_row[&victim] >= 1);
        // three of the four online validators vote to remove it
        let action = GovAction::RemoveValidator { address: victim };
        let height = n.chain.height();
        let voters: Vec<&Keypair> = n
            .vals
            .iter()
            .filter(|k| k.address() != victim)
            .take(3)
            .collect();
        for kp in &voters {
            n.chain
                .submit_vote(GovVote::new_signed(kp, action.clone(), height + 10))
                .unwrap();
        }
        loop {
            slot += 1;
            if n.chain.slot_owner(slot) != victim {
                break;
            }
        }
        let b = n.produce(slot);
        assert_eq!(b.votes.len(), 3);
        let m = n.chain.metrics();
        assert!(!m.validators.contains(&victim));
        assert_eq!(m.validators.len(), 4);
        assert!(!m.missed_in_a_row.contains_key(&victim));
        let ev = m.governance_events.last().unwrap();
        assert!(ev.enacted);
        assert_eq!(ev.action, action);
        assert_eq!(ev.voters.len(), 3);
        assert!(m.pending_proposals.is_empty());
        assert_eq!(n.chain.mempool().vote_count(), 0);
    }

    #[test]
    fn minority_vote_stays_pending_and_fee_floor_follows_governance() {
        let mut n = net();
        let act = GovAction::SetFeeFloor { floor: 2 };
        n.chain
            .submit_vote(GovVote::new_signed(&n.vals[0], act.clone(), 20))
            .unwrap();
        n.produce(1);
        let m = n.chain.metrics();
        assert_eq!(m.fee_floor, 1);
        assert_eq!(m.pending_proposals.len(), 1);
        assert_eq!(m.pending_proposals[0].voters, vec![n.vals[0].address()]);
        assert_eq!(m.pending_proposals[0].votes_needed, 2);
        n.chain
            .submit_vote(GovVote::new_signed(&n.vals[1], act, 20))
            .unwrap();
        n.produce(2);
        assert_eq!(n.chain.metrics().fee_floor, 2);
        assert!(matches!(
            n.chain
                .submit_transaction(Transaction::new_signed(&n.alice, n.bob, 1, 1, 0)),
            Err(ChainError::FeeTooLow { .. })
        ));
    }

    #[test]
    fn vote_pool_refuses_votes_that_could_never_be_included() {
        let mut n = net();
        let act = GovAction::SetFeeFloor { floor: 7 };
        let outsider = Keypair::insecure_from_label("outsider");
        assert!(matches!(
            n.chain
                .submit_vote(GovVote::new_signed(&outsider, act.clone(), 10)),
            Err(ChainError::NotValidator(_))
        ));
        n.produce(1);
        n.produce(2);
        assert!(matches!(
            n.chain
                .submit_vote(GovVote::new_signed(&n.vals[0], act.clone(), 2)),
            Err(ChainError::VoteExpired { .. })
        ));
        assert!(matches!(
            n.chain
                .submit_vote(GovVote::new_signed(&n.vals[0], act.clone(), 10_000)),
            Err(ChainError::VoteTtlTooLong { .. })
        ));
        // once a vote is on chain, the same vote is redundant
        n.chain
            .submit_vote(GovVote::new_signed(&n.vals[0], act.clone(), 10))
            .unwrap();
        n.produce(3);
        assert_eq!(
            n.chain
                .submit_vote(GovVote::new_signed(&n.vals[0], act, 10)),
            Err(ChainError::DuplicateVote)
        );
        assert_eq!(n.chain.mempool().vote_count(), 0);
    }

    #[test]
    fn reorg_keeps_votes_of_a_validator_restored_on_the_new_branch() {
        // Node a pools v3's own vote. Block 1, built elsewhere without that
        // vote, removes v3; a then builds on it. A longer branch that never
        // removed v3 wins, and v3's vote must still be in a's pool.
        let mut a = net_with(4);
        let mut other = net_with(4);
        let mut longer = net_with(4);
        let v3 = a.vals[3].address();
        let own = GovVote::new_signed(&a.vals[3], GovAction::SetFeeFloor { floor: 9 }, 60);
        let own_id = own.id();
        a.chain.submit_vote(own).unwrap();
        let rm = GovAction::RemoveValidator { address: v3 };
        for kp in &other.vals[..3] {
            other
                .chain
                .submit_vote(GovVote::new_signed(kp, rm.clone(), 60))
                .unwrap();
        }
        let removal = other.produce(1);
        a.chain.import_block(removal).unwrap();
        assert!(!a.chain.validators().contains(&v3));
        a.produce(2); // v3 is not in this branch's set: its vote is skipped
        assert_eq!(a.chain.mempool().vote_count(), 1, "kept, not evicted");

        for s in [3, 4, 5] {
            longer.produce(s);
        }
        for h in 1..=3 {
            a.chain
                .import_block(longer.chain.block(h).unwrap().clone())
                .unwrap();
        }
        assert_eq!(a.chain.tip().hash(), longer.chain.tip().hash());
        assert!(a.chain.validators().contains(&v3));
        let blk = a.produce(6);
        assert!(blk.votes.iter().any(|v| v.id() == own_id));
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
        let mut other_slot = base.clone();
        other_slot.slot_ms += 1;
        assert_ne!(hash(base), hash(other_slot));
    }

    #[test]
    fn metrics_json_round_trip() {
        let mut n = net();
        n.chain
            .submit_vote(GovVote::new_signed(
                &n.vals[0],
                GovAction::SetFeeFloor { floor: 3 },
                9,
            ))
            .unwrap();
        n.produce(1);
        let m = n.chain.metrics();
        let json = serde_json::to_string(&m).unwrap();
        assert!(json.contains(r#""total_supply":"1000""#));
        assert!(json.contains(r#""kind":"set_fee_floor""#));
        assert_eq!(serde_json::from_str::<ChainMetrics>(&json).unwrap(), m);
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;
    use crate::mempool::MAX_TXS_PER_SENDER;

    fn setup() -> (Chain, Keypair, Keypair, Address) {
        let v = Keypair::insecure_from_label("adm-v");
        let alice = Keypair::insecure_from_label("adm-alice");
        let bob = Keypair::insecure_from_label("adm-bob").address();
        let cfg = GenesisConfig::new(vec![v.address()], vec![(alice.address(), 1_000_000)]);
        (Chain::new(cfg).unwrap(), v, alice, bob)
    }

    #[test]
    fn stale_nonce_is_refused() {
        let (mut chain, v, alice, bob) = setup();
        chain
            .submit_transaction(Transaction::new_signed(&alice, bob, 1, 1, 0))
            .unwrap();
        chain.produce_block(&v, 1_000).unwrap(); // alice's nonce is now 1
        let old = Transaction::new_signed(&alice, bob, 2, 1, 0);
        assert_eq!(
            chain.submit_transaction(old),
            Err(ChainError::BadNonce {
                expected: 1,
                got: 0
            })
        );
    }

    #[test]
    fn nonce_too_far_ahead_is_refused() {
        let (mut chain, _v, alice, bob) = setup();
        let far = Transaction::new_signed(&alice, bob, 1, 1, MAX_NONCE_AHEAD);
        assert!(matches!(
            chain.submit_transaction(far),
            Err(ChainError::NonceTooFar { .. })
        ));
        let edge = Transaction::new_signed(&alice, bob, 1, 1, MAX_NONCE_AHEAD - 1);
        assert!(chain.submit_transaction(edge).is_ok());
    }

    #[test]
    fn one_sender_cannot_fill_the_pool() {
        let (mut chain, _v, alice, bob) = setup();
        for n in 0..MAX_TXS_PER_SENDER as u64 {
            chain
                .submit_transaction(Transaction::new_signed(&alice, bob, 1, 1, n))
                .unwrap();
        }
        let extra = Transaction::new_signed(&alice, bob, 1, 1, MAX_TXS_PER_SENDER as u64);
        assert_eq!(
            chain.submit_transaction(extra),
            Err(ChainError::SenderQueueFull {
                max: MAX_TXS_PER_SENDER
            })
        );
    }

    #[test]
    fn included_transactions_free_the_sender_quota() {
        let (mut chain, v, alice, bob) = setup();
        let n = MAX_TXS_PER_SENDER as u64;
        for i in 0..n {
            chain
                .submit_transaction(Transaction::new_signed(&alice, bob, 1, 1, i))
                .unwrap();
        }
        chain.produce_block(&v, 1_000).unwrap(); // all of them are included
        assert!(chain.mempool().is_empty());
        chain
            .submit_transaction(Transaction::new_signed(&alice, bob, 1, 1, n))
            .unwrap();
    }
}

#[cfg(test)]
mod gov_rule_tests {
    use super::*;
    use crate::governance::GovRules;

    fn chain_with(n: usize, rules: GovRules) -> (Chain, Vec<Keypair>) {
        let vals: Vec<Keypair> = (0..n)
            .map(|i| Keypair::insecure_from_label(&format!("rule-v{i}")))
            .collect();
        let mut cfg = GenesisConfig::new(vals.iter().map(|k| k.address()).collect(), vec![]);
        cfg.gov_rules = rules;
        (Chain::new(cfg).unwrap(), vals)
    }

    /// Have a strict majority vote for `action`, then produce the next block,
    /// which enacts it (or records why it could not be).
    fn enact(chain: &mut Chain, vals: &[Keypair], action: GovAction) -> GovEvent {
        let live_until = chain.height() + 100;
        let needed = vals.len() / 2 + 1;
        for v in &vals[..needed] {
            chain
                .submit_vote(GovVote::new_signed(v, action.clone(), live_until))
                .unwrap();
        }
        let slot = chain.tip().header.slot + 1;
        let owner = chain.slot_owner(slot);
        let kp = vals.iter().find(|k| k.address() == owner).unwrap();
        chain.produce_block(kp, slot * 1_000).unwrap();
        chain.metrics().governance_events.last().unwrap().clone()
    }

    #[test]
    fn fee_floor_must_stay_in_range_and_step() {
        let (mut chain, vals) = chain_with(3, GovRules::default());
        let e = enact(&mut chain, &vals, GovAction::SetFeeFloor { floor: 5_000 });
        assert!(!e.enacted, "above the maximum");
        assert_eq!(chain.state().fee_floor, 1);
        // 1 -> 4 is a x4 step, more than the x2 allowed
        let e = enact(&mut chain, &vals, GovAction::SetFeeFloor { floor: 4 });
        assert!(!e.enacted, "step too large");
        assert_eq!(chain.state().fee_floor, 1);
        let e = enact(&mut chain, &vals, GovAction::SetFeeFloor { floor: 2 });
        assert!(e.enacted);
        assert_eq!(chain.state().fee_floor, 2);
    }

    #[test]
    fn additions_need_the_allowlist() {
        let newcomer = Keypair::insecure_from_label("rule-newcomer").address();
        let (mut chain, vals) = chain_with(3, GovRules::default());
        let e = enact(
            &mut chain,
            &vals,
            GovAction::AddValidator { address: newcomer },
        );
        assert!(!e.enacted);
        assert!(!chain.validators().contains(&newcomer));

        let rules = GovRules {
            validator_allowlist: vec![newcomer],
            ..GovRules::default()
        };
        let (mut chain, vals) = chain_with(3, rules);
        let e = enact(
            &mut chain,
            &vals,
            GovAction::AddValidator { address: newcomer },
        );
        assert!(e.enacted);
        assert!(chain.validators().contains(&newcomer));
    }

    #[test]
    fn removals_cannot_go_below_the_minimum() {
        let (mut chain, vals) = chain_with(3, GovRules::default());
        let e = enact(
            &mut chain,
            &vals,
            GovAction::RemoveValidator {
                address: vals[2].address(),
            },
        );
        assert!(!e.enacted, "3 -> 2 is below min_validators = 3");
        assert_eq!(chain.validators().len(), 3);
    }

    #[test]
    fn a_rule_refusal_does_not_stop_the_block() {
        let (mut chain, vals) = chain_with(3, GovRules::default());
        enact(&mut chain, &vals, GovAction::SetFeeFloor { floor: 5_000 });
        assert_eq!(chain.height(), 1, "the block itself was accepted");
    }

    #[test]
    fn invalid_rules_stop_genesis() {
        let v = Keypair::insecure_from_label("rule-bad").address();
        let mut cfg = GenesisConfig::new(vec![v], vec![]);
        cfg.gov_rules.min_fee_floor = 0;
        assert!(matches!(
            Chain::new(cfg),
            Err(ChainError::InvalidGenesis(_))
        ));
    }

    #[test]
    fn rules_are_part_of_the_genesis_commitment() {
        let v = Keypair::insecure_from_label("rule-c").address();
        let a = GenesisConfig::new(vec![v], vec![]);
        let mut b = a.clone();
        b.gov_rules.max_fee_floor = 2_000;
        assert_ne!(a.commitment(), b.commitment());
    }
}
