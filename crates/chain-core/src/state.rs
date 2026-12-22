use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::crypto::Address;
use crate::error::{ChainError, Result};
use crate::tx::Transaction;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Account {
    pub balance: u64,
    pub nonce: u64,
}

/// Account balances and nonces. Fees are credited to the block proposer.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ledger {
    accounts: BTreeMap<Address, Account>,
}

impl Ledger {
    pub fn with_allocations(allocs: impl IntoIterator<Item = (Address, u64)>) -> Self {
        let mut l = Ledger::default();
        for (addr, bal) in allocs {
            l.accounts.entry(addr).or_default().balance = bal;
        }
        l
    }

    pub fn account(&self, addr: &Address) -> Account {
        self.accounts.get(addr).copied().unwrap_or_default()
    }

    /// Check a transaction against current state without applying it.
    pub fn check(&self, tx: &Transaction) -> Result<()> {
        tx.verify_signature()?;
        let acct = self.account(&tx.from);
        if tx.nonce != acct.nonce {
            return Err(ChainError::BadNonce {
                expected: acct.nonce,
                got: tx.nonce,
            });
        }
        let need = tx.amount.checked_add(tx.fee).ok_or(ChainError::Overflow)?;
        if acct.balance < need {
            return Err(ChainError::InsufficientBalance {
                have: acct.balance,
                need,
            });
        }
        let to_balance = if tx.to == tx.from {
            acct.balance - need
        } else {
            self.account(&tx.to).balance
        };
        to_balance
            .checked_add(tx.amount)
            .ok_or(ChainError::Overflow)?;
        Ok(())
    }

    pub fn apply(&mut self, tx: &Transaction, proposer: &Address) -> Result<()> {
        self.check(tx)?;
        let from = self.accounts.entry(tx.from).or_default();
        from.balance -= tx.amount + tx.fee;
        from.nonce += 1;
        let to = self.accounts.entry(tx.to).or_default();
        to.balance += tx.amount;
        let p = self.accounts.entry(*proposer).or_default();
        p.balance = p.balance.checked_add(tx.fee).ok_or(ChainError::Overflow)?;
        Ok(())
    }

    pub fn total_supply(&self) -> u128 {
        self.accounts.values().map(|a| a.balance as u128).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::Keypair;

    #[test]
    fn apply_moves_funds_and_conserves_supply() {
        let alice = Keypair::insecure_from_label("alice");
        let bob = Keypair::insecure_from_label("bob").address();
        let val = Keypair::insecure_from_label("val").address();
        let mut l = Ledger::with_allocations([(alice.address(), 100)]);
        let tx = Transaction::new_signed(&alice, bob, 30, 2, 0);
        l.apply(&tx, &val).unwrap();
        assert_eq!(
            l.account(&alice.address()),
            Account {
                balance: 68,
                nonce: 1
            }
        );
        assert_eq!(l.account(&bob).balance, 30);
        assert_eq!(l.account(&val).balance, 2);
        assert_eq!(l.total_supply(), 100);
        // replay is rejected by the nonce
        assert!(matches!(
            l.apply(&tx, &val),
            Err(ChainError::BadNonce { .. })
        ));
    }

    #[test]
    fn rejects_overspend() {
        let alice = Keypair::insecure_from_label("alice");
        let bob = Keypair::insecure_from_label("bob").address();
        let l = Ledger::with_allocations([(alice.address(), 10)]);
        let tx = Transaction::new_signed(&alice, bob, 10, 1, 0);
        assert!(matches!(
            l.check(&tx),
            Err(ChainError::InsufficientBalance { .. })
        ));
    }
}
