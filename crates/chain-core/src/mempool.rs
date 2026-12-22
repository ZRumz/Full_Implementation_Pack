use std::collections::{BTreeMap, HashMap};

use crate::crypto::{Address, Hash};
use crate::error::{ChainError, Result};
use crate::state::Ledger;
use crate::tx::Transaction;

/// Pending transactions, bounded in size, with a fee floor that the
/// management agents can raise under load.
#[derive(Clone, Debug)]
pub struct Mempool {
    txs: HashMap<Hash, Transaction>,
    max_size: usize,
    fee_floor: u64,
}

impl Mempool {
    pub fn new(max_size: usize, fee_floor: u64) -> Self {
        Mempool {
            txs: HashMap::new(),
            max_size,
            fee_floor,
        }
    }

    pub fn len(&self) -> usize {
        self.txs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.txs.is_empty()
    }

    pub fn capacity(&self) -> usize {
        self.max_size
    }

    pub fn fee_floor(&self) -> u64 {
        self.fee_floor
    }

    pub fn set_fee_floor(&mut self, floor: u64) {
        self.fee_floor = floor;
    }

    /// Admit a transaction whose signature is valid and whose fee clears the
    /// floor. Nonce and balance are checked later, at block assembly, since
    /// they depend on what else gets included first.
    pub fn insert(&mut self, tx: Transaction) -> Result<Hash> {
        if tx.fee < self.fee_floor {
            return Err(ChainError::FeeTooLow {
                fee: tx.fee,
                floor: self.fee_floor,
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
        self.txs.insert(id, tx);
        Ok(id)
    }

    pub fn remove(&mut self, id: &Hash) -> Option<Transaction> {
        self.txs.remove(id)
    }

    /// Choose up to `limit` transactions that apply cleanly in order on top
    /// of `ledger`. Senders are visited highest-fee first; each sender's
    /// transactions go in nonce order. Transactions that can never apply
    /// (stale nonce, bad signature) are returned as `stale` for eviction.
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::Keypair;

    #[test]
    fn admission_rules() {
        let a = Keypair::insecure_from_label("a");
        let to = Keypair::insecure_from_label("b").address();
        let mut m = Mempool::new(1, 2);
        let cheap = Transaction::new_signed(&a, to, 1, 1, 0);
        assert!(matches!(m.insert(cheap), Err(ChainError::FeeTooLow { .. })));
        let tx = Transaction::new_signed(&a, to, 1, 2, 0);
        m.insert(tx.clone()).unwrap();
        assert_eq!(m.insert(tx), Err(ChainError::DuplicateTransaction));
        let tx2 = Transaction::new_signed(&a, to, 1, 2, 1);
        assert_eq!(m.insert(tx2), Err(ChainError::MempoolFull));
    }

    #[test]
    fn select_orders_by_nonce_and_skips_gaps() {
        let a = Keypair::insecure_from_label("a");
        let to = Keypair::insecure_from_label("b").address();
        let ledger = Ledger::with_allocations([(a.address(), 100)]);
        let mut m = Mempool::new(10, 0);
        m.insert(Transaction::new_signed(&a, to, 1, 1, 1)).unwrap();
        m.insert(Transaction::new_signed(&a, to, 1, 1, 0)).unwrap();
        m.insert(Transaction::new_signed(&a, to, 1, 1, 3)).unwrap(); // gap at 2
        let (picked, stale) = m.select(&ledger, 10);
        assert_eq!(
            picked.iter().map(|t| t.nonce).collect::<Vec<_>>(),
            vec![0, 1]
        );
        assert!(stale.is_empty());
    }
}
