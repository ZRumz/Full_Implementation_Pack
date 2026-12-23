use serde::{Deserialize, Serialize};

use crate::crypto::{Address, Hash, Keypair};
use crate::error::Result;
use crate::tx::{hex_bytes, Transaction};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockHeader {
    pub height: u64,
    pub parent: Hash,
    pub timestamp_ms: u64,
    pub tx_root: Hash,
    pub proposer: Address,
}

impl BlockHeader {
    pub fn signing_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(17 + 8 + 32 + 8 + 32 + 32);
        out.extend_from_slice(b"agentnet/block/v1");
        out.extend_from_slice(&self.height.to_be_bytes());
        out.extend_from_slice(&self.parent.0);
        out.extend_from_slice(&self.timestamp_ms.to_be_bytes());
        out.extend_from_slice(&self.tx_root.0);
        out.extend_from_slice(&self.proposer.0);
        out
    }

    pub fn hash(&self) -> Hash {
        Hash::digest(&self.signing_bytes())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Block {
    pub header: BlockHeader,
    pub txs: Vec<Transaction>,
    #[serde(with = "hex_bytes")]
    pub signature: Vec<u8>,
}

impl Block {
    pub fn new_signed(
        kp: &Keypair,
        height: u64,
        parent: Hash,
        timestamp_ms: u64,
        txs: Vec<Transaction>,
    ) -> Self {
        let header = BlockHeader {
            height,
            parent,
            timestamp_ms,
            tx_root: merkle_root(&txs),
            proposer: kp.address(),
        };
        let signature = kp.sign(&header.signing_bytes());
        Block {
            header,
            txs,
            signature,
        }
    }

    pub fn hash(&self) -> Hash {
        self.header.hash()
    }

    pub fn verify_signature(&self) -> Result<()> {
        self.header
            .proposer
            .verify(&self.header.signing_bytes(), &self.signature)
    }
}

/// Binary Merkle root over transaction ids. An odd node is paired with
/// itself; the empty list hashes to `Hash::ZERO`. Leaves and inner nodes
/// carry different prefixes so a leaf can never pose as an inner node.
pub fn merkle_root(txs: &[Transaction]) -> Hash {
    if txs.is_empty() {
        return Hash::ZERO;
    }
    let mut level: Vec<Hash> = txs
        .iter()
        .map(|tx| {
            let mut b = vec![0u8];
            b.extend_from_slice(&tx.id().0);
            Hash::digest(&b)
        })
        .collect();
    while level.len() > 1 {
        level = level
            .chunks(2)
            .map(|pair| {
                let right = pair.get(1).unwrap_or(&pair[0]);
                let mut b = vec![1u8];
                b.extend_from_slice(&pair[0].0);
                b.extend_from_slice(&right.0);
                Hash::digest(&b)
            })
            .collect();
    }
    level[0]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merkle_root_depends_on_order_and_content() {
        let a = Keypair::insecure_from_label("a");
        let to = Keypair::insecure_from_label("b").address();
        let t1 = Transaction::new_signed(&a, to, 1, 1, 0);
        let t2 = Transaction::new_signed(&a, to, 2, 1, 1);
        let t3 = Transaction::new_signed(&a, to, 3, 1, 2);
        assert_eq!(merkle_root(&[]), Hash::ZERO);
        assert_ne!(
            merkle_root(&[t1.clone(), t2.clone()]),
            merkle_root(&[t2.clone(), t1.clone()])
        );
        assert_ne!(
            merkle_root(&[t1.clone(), t2.clone()]),
            merkle_root(&[t1, t2, t3])
        );
    }

    #[test]
    fn block_signature_covers_header() {
        let v = Keypair::insecure_from_label("validator");
        let mut b = Block::new_signed(&v, 1, Hash::ZERO, 1000, vec![]);
        assert!(b.verify_signature().is_ok());
        b.header.timestamp_ms += 1;
        assert!(b.verify_signature().is_err());
    }
}
