use serde::{Deserialize, Serialize};

use crate::crypto::{Address, Hash, Keypair};
use crate::error::Result;

/// A signed value transfer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transaction {
    pub from: Address,
    pub to: Address,
    pub amount: u64,
    pub fee: u64,
    pub nonce: u64,
    #[serde(with = "hex_bytes")]
    pub signature: Vec<u8>,
}

impl Transaction {
    pub fn new_signed(kp: &Keypair, to: Address, amount: u64, fee: u64, nonce: u64) -> Self {
        let mut tx = Transaction {
            from: kp.address(),
            to,
            amount,
            fee,
            nonce,
            signature: Vec::new(),
        };
        tx.signature = kp.sign(&tx.signing_bytes());
        tx
    }

    /// Fixed-layout bytes covered by the signature. A domain tag keeps a
    /// transaction signature from ever being valid as a block signature.
    pub fn signing_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + 32 + 32 + 24);
        out.extend_from_slice(b"agentnet/tx/v1");
        out.extend_from_slice(&self.from.0);
        out.extend_from_slice(&self.to.0);
        out.extend_from_slice(&self.amount.to_be_bytes());
        out.extend_from_slice(&self.fee.to_be_bytes());
        out.extend_from_slice(&self.nonce.to_be_bytes());
        out
    }

    pub fn id(&self) -> Hash {
        let mut bytes = self.signing_bytes();
        bytes.extend_from_slice(&self.signature);
        Hash::digest(&bytes)
    }

    pub fn verify_signature(&self) -> Result<()> {
        self.from.verify(&self.signing_bytes(), &self.signature)
    }
}

pub(crate) mod hex_bytes {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(b: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&hex::encode(b))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        hex::decode(String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_tx_verifies_and_tamper_fails() {
        let alice = Keypair::insecure_from_label("alice");
        let bob = Keypair::insecure_from_label("bob").address();
        let mut tx = Transaction::new_signed(&alice, bob, 10, 1, 0);
        assert!(tx.verify_signature().is_ok());
        tx.amount = 11;
        assert!(tx.verify_signature().is_err());
    }

    #[test]
    fn json_round_trip() {
        let alice = Keypair::insecure_from_label("alice");
        let bob = Keypair::insecure_from_label("bob").address();
        let tx = Transaction::new_signed(&alice, bob, 10, 1, 0);
        let json = serde_json::to_string(&tx).unwrap();
        let back: Transaction = serde_json::from_str(&json).unwrap();
        assert_eq!(back, tx);
        assert_eq!(back.id(), tx.id());
    }
}
