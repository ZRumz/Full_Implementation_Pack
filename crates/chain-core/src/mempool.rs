use std::collections::{BTreeMap, HashMap};

use crate::consensus::ValidatorSet;
use crate::crypto::{Address, Hash};
use crate::error::{ChainError, Result};
use crate::governance::{GovVote, Governance, MAX_VOTE_TTL};
use crate::state::Ledger;
use crate::tx::Transaction;

/// Most pending votes kept, separate from the transaction limit so a flood
/// of transactions cannot crowd out governance.
pub const MAX_PENDING_VOTES: usize = 4_096;

/// Most pending transactions one sender may have in the pool. Without a cap,
/// one account could fill the whole pool and shut out everyone else.
pub const MAX_TXS_PER_SENDER: usize = 32;

/// How far ahead of the account's nonce a pending transaction may be. Nonces
/// further ahead cannot apply for a long time, so they are refused at the door.
pub const MAX_NONCE_AHEAD: u64 = 64;

/// Pending transactions and governance votes. The fee floor is part of
/// chain state (governance changes it), so it is passed in on admission.
#[derive(Clone, Debug)]
pub struct Mempool {
    txs: HashMap<Hash, Transaction>,
    per_sender: HashMap<Address, usize>,
    votes: HashMap<Hash, GovVote>,
    max_size: usize,
}

impl Mempool {
    pub fn new(max_size: usize) -> Self {
        Mempool {
            txs: HashMap::new(),
            per_sender: HashMap::new(),
            votes: HashMap::new(),
            max_size,
        }
    }

    pub fn len(&self) -> usize {
        self.txs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.txs.is_empty()
    }

    pub fn vote_count(&self) -> usize {
        self.votes.len()
    }

    pub fn capacity(&self) -> usize {
        self.max_size
    }

    /// Admit a transaction whose signature is valid and whose fee clears the
    /// floor. Nonce and balance are checked later, at block assembly, since
    /// they depend on what else gets included first.
    pub fn insert(&mut self, tx: Transaction, fee_floor: u64) -> Result<Hash> {
        if tx.fee < fee_floor {
            return Err(ChainError::FeeTooLow {
                fee: tx.fee,
                floor: fee_floor,
            });
        }
        tx.verify_signature()?;
        let id = tx.id();
        if self.txs.contains_key(&id) {
            return Err(ChainError::DuplicateTransaction);
        }
        if self.txs.len() >= self.max_size {
            return Err(ChainError::MempoolFull);
        }
        let from = tx.from;
        if self.per_sender.get(&from).copied().unwrap_or(0) >= MAX_TXS_PER_SENDER {
            return Err(ChainError::SenderQueueFull {
                max: MAX_TXS_PER_SENDER,
            });
        }
        self.txs.insert(id, tx);
        *self.per_sender.entry(from).or_default() += 1;
        Ok(id)
    }

    pub fn remove(&mut self, id: &Hash) -> Option<Transaction> {
        let tx = self.txs.remove(id)?;
        if let Some(n) = self.per_sender.get_mut(&tx.from) {
            *n -= 1;
            if *n == 0 {
                self.per_sender.remove(&tx.from);
            }
        }
        Some(tx)
    }

    /// Admit a vote with a valid signature. Whether the voter is a validator
    /// and the vote still live is checked at block assembly.
    /// Add a vote to the pool. Only the signature is checked here: callers
    /// with chain state (`Chain::submit_vote`) also check that the voter is
    /// a validator and the vote is live, so outsiders cannot fill the pool.
    pub fn insert_vote(&mut self, vote: GovVote) -> Result<Hash> {
        vote.verify_signature()?;
        let id = vote.id();
        if self.votes.contains_key(&id) {
            return Err(ChainError::DuplicateVoteInPool);
        }
        if self.votes.len() >= MAX_PENDING_VOTES {
            return Err(ChainError::MempoolFull);
        }
        self.votes.insert(id, vote);
        Ok(id)
    }

    pub fn remove_vote(&mut self, id: &Hash) -> Option<GovVote> {
        self.votes.remove(id)
    }

    /// Choose up to `limit` transactions that apply cleanly in order on top
    /// of `ledger`. Senders are visited highest-fee first; each sender's
    /// transactions go in nonce order. Transactions that can never apply
    /// (stale nonce) are returned as `stale` for eviction.
    pub fn select(&self, ledger: &Ledger, limit: usize) -> (Vec<Transaction>, Vec<Hash>) {
        let mut by_sender: BTreeMap<Address, Vec<&Transaction>> = BTreeMap::new();
        for tx in self.txs.values() {
            by_sender.entry(tx.from).or_default().push(tx);
        }
        let mut queues: Vec<Vec<&Transaction>> = by_sender
            .into_values()
            .map(|mut v| {
                v.sort_by_key(|t| (t.nonce, std::cmp::Reverse(t.fee)));
                v
            })
            .collect();
        queues.sort_by_key(|q| std::cmp::Reverse(q.iter().map(|t| t.fee).max().unwrap_or(0)));

        let mut scratch = ledger.clone();
        let mut picked = Vec::new();
        let mut stale = Vec::new();
        // Fees go to a throwaway address during the dry run; only ordering
        // and validity matter here.
        let sink = Address([0u8; 32]);
        for q in queues {
            for tx in q {
                if picked.len() >= limit {
                    return (picked, stale);
                }
                let expected = scratch.account(&tx.from).nonce;
                if tx.nonce < expected {
                    stale.push(tx.id());
                    continue;
                }
                match scratch.apply(tx, &sink) {
                    Ok(()) => picked.push(tx.clone()),
                    // A gap or a shortfall: later nonces from this sender
                    // cannot apply either, so move on to the next sender.
                    Err(_) => break,
                }
            }
        }
        (picked, stale)
    }

    /// Choose up to `limit` votes that the block at `height` may carry:
    /// from current validators, live at `height`, within the TTL limit, not
    /// already recorded on chain, and only the longest-lived vote for each
    /// (voter, action). Votes that can never be included are `stale`.
    pub fn select_votes(
        &self,
        gov: &Governance,
        validators: &ValidatorSet,
        height: u64,
        limit: usize,
    ) -> (Vec<GovVote>, Vec<Hash>) {
        let mut best: BTreeMap<(Hash, Address), (&GovVote, Hash)> = BTreeMap::new();
        let mut stale = Vec::new();
        for (id, v) in &self.votes {
            if v.expires_at < height || gov.has_vote(&v.action, &v.voter, v.expires_at) {
                stale.push(*id);
                continue;
            }
            // Skipped but kept: a voter missing from this branch's set may
            // still be a validator on a branch a reorg switches to, and the
            // vote leaves the pool when it expires. Outsiders never get in:
            // `Chain::submit_vote` admits only current validators' votes.
            if !validators.contains(&v.voter) || v.expires_at > height + MAX_VOTE_TTL {
                continue;
            }
            let key = (v.action.id(), v.voter);
            match best
                .get(&key)
                .map(|(cur, cur_id)| (cur.expires_at, *cur_id))
            {
                Some((cur_exp, _)) if cur_exp >= v.expires_at => stale.push(*id),
                Some((_, cur_id)) => {
                    stale.push(cur_id);
                    best.insert(key, (v, *id));
                }
                None => {
                    best.insert(key, (v, *id));
                }
            }
        }
        let picked = best
            .into_values()
            .take(limit)
            .map(|(v, _)| v.clone())
            .collect();
        (picked, stale)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::Keypair;
    use crate::governance::GovAction;

    #[test]
    fn admission_rules() {
        let a = Keypair::insecure_from_label("a");
        let to = Keypair::insecure_from_label("b").address();
        let mut m = Mempool::new(1);
        let cheap = Transaction::new_signed(&a, to, 1, 1, 0);
        assert!(matches!(
            m.insert(cheap, 2),
            Err(ChainError::FeeTooLow { .. })
        ));
        let tx = Transaction::new_signed(&a, to, 1, 2, 0);
        m.insert(tx.clone(), 2).unwrap();
        assert_eq!(m.insert(tx, 2), Err(ChainError::DuplicateTransaction));
        let tx2 = Transaction::new_signed(&a, to, 1, 2, 1);
        assert_eq!(m.insert(tx2, 2), Err(ChainError::MempoolFull));
    }

    #[test]
    fn select_orders_by_nonce_and_skips_gaps() {
        let a = Keypair::insecure_from_label("a");
        let to = Keypair::insecure_from_label("b").address();
        let ledger = Ledger::with_allocations([(a.address(), 100)]);
        let mut m = Mempool::new(10);
        m.insert(Transaction::new_signed(&a, to, 1, 1, 1), 0)
            .unwrap();
        m.insert(Transaction::new_signed(&a, to, 1, 1, 0), 0)
            .unwrap();
        m.insert(Transaction::new_signed(&a, to, 1, 1, 3), 0)
            .unwrap(); // gap at 2
        let (picked, stale) = m.select(&ledger, 10);
        assert_eq!(
            picked.iter().map(|t| t.nonce).collect::<Vec<_>>(),
            vec![0, 1]
        );
        assert!(stale.is_empty());
    }

    #[test]
    fn select_votes_keeps_best_and_drops_dead() {
        let v = Keypair::insecure_from_label("v");
        let outsider = Keypair::insecure_from_label("o");
        let vals = ValidatorSet::new(vec![v.address()]).unwrap();
        let act = GovAction::SetFeeFloor { floor: 4 };
        let mut m = Mempool::new(10);
        let short = m
            .insert_vote(GovVote::new_signed(&v, act.clone(), 5))
            .unwrap();
        m.insert_vote(GovVote::new_signed(&v, act.clone(), 9))
            .unwrap();
        let expired = m
            .insert_vote(GovVote::new_signed(&v, act.clone(), 1))
            .unwrap();
        m.insert_vote(GovVote::new_signed(&outsider, act, 9))
            .unwrap();
        let (picked, mut stale) = m.select_votes(&Governance::default(), &vals, 3, 10);
        assert_eq!(picked.len(), 1);
        assert_eq!(picked[0].expires_at, 9);
        stale.sort();
        let mut want = vec![short, expired];
        want.sort();
        assert_eq!(stale, want);
    }
}
