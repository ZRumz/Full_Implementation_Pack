use serde::{Deserialize, Serialize};

use crate::crypto::Address;
use crate::error::{ChainError, Result};

/// Proof-of-authority validator set with a round-robin schedule: the
/// proposer for height `h` is `validators[h % len]`.
///
/// Membership changes are the main lever the management agents have over
/// consensus, so they are explicit, validated operations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidatorSet {
    validators: Vec<Address>,
}

impl ValidatorSet {
    pub fn new(validators: Vec<Address>) -> Result<Self> {
        if validators.is_empty() {
            return Err(ChainError::EmptyValidatorSet);
        }
        let mut set = ValidatorSet {
            validators: Vec::with_capacity(validators.len()),
        };
        for v in validators {
            set.add(v)?;
        }
        Ok(set)
    }

    pub fn members(&self) -> &[Address] {
        &self.validators
    }

    pub fn len(&self) -> usize {
        self.validators.len()
    }

    pub fn is_empty(&self) -> bool {
        self.validators.is_empty()
    }

    pub fn contains(&self, addr: &Address) -> bool {
        self.validators.contains(addr)
    }

    pub fn proposer_for(&self, height: u64) -> Address {
        self.validators[(height % self.validators.len() as u64) as usize]
    }

    pub fn add(&mut self, addr: Address) -> Result<()> {
        if self.contains(&addr) {
            return Err(ChainError::DuplicateValidator(addr.to_hex()));
        }
        self.validators.push(addr);
        Ok(())
    }

    /// Remove a validator. The last validator cannot be removed: an empty
    /// set would halt the chain for good.
    pub fn remove(&mut self, addr: &Address) -> Result<()> {
        let idx = self
            .validators
            .iter()
            .position(|v| v == addr)
            .ok_or_else(|| ChainError::UnknownValidator(addr.to_hex()))?;
        if self.validators.len() == 1 {
            return Err(ChainError::EmptyValidatorSet);
        }
        self.validators.remove(idx);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::Keypair;

    fn addr(l: &str) -> Address {
        Keypair::insecure_from_label(l).address()
    }

    #[test]
    fn round_robin() {
        let set = ValidatorSet::new(vec![addr("a"), addr("b"), addr("c")]).unwrap();
        assert_eq!(set.proposer_for(0), addr("a"));
        assert_eq!(set.proposer_for(4), addr("b"));
    }

    #[test]
    fn membership_rules() {
        assert_eq!(
            ValidatorSet::new(vec![]),
            Err(ChainError::EmptyValidatorSet)
        );
        let mut set = ValidatorSet::new(vec![addr("a")]).unwrap();
        assert!(set.add(addr("a")).is_err());
        assert_eq!(set.remove(&addr("a")), Err(ChainError::EmptyValidatorSet));
        set.add(addr("b")).unwrap();
        set.remove(&addr("a")).unwrap();
        assert_eq!(set.members(), &[addr("b")]);
        assert!(set.remove(&addr("zzz")).is_err());
    }
}
