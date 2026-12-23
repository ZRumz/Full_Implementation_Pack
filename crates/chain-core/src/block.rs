use serde::{Deserialize, Serialize};

use crate::crypto::{Address, Hash, Keypair};
use crate::error::Result;
use crate::governance::GovVote;
use crate::tx::{hex_bytes, Transaction};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockHeader {
    pub height: u64,
    pub parent: Hash,
    /// Time slot this block was produced in: `timestamp_ms / slot_ms`.
    pub slot: u64,
    pub timestamp_ms: u64,
    pub tx_root: Hash,
    pub gov_root: Hash,
    pub proposer: Address,
}

impl BlockHeader {
    pub fn signing_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(17 + 8 + 32 + 8 + 8 + 32 + 32 + 32);
        out.extend_from_slice(b"agentnet/block/v2");
        out.extend_from_slice(&self.height.to_be_bytes());
        out.extend_from_slice(&self.parent.0);
        out.extend_from_slice(&self.slot.to_be_bytes());
        out.extend_from_slice(&self.timestamp_ms.to_be_bytes());
        out.extend_from_slice(&self.tx_root.0);
        out.extend_from_slice(&self.gov_root.0);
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
    #[serde(default)]
    pub votes: Vec<GovVote>,
    #[serde(with = "hex_bytes")]
    pub signature: Vec<u8>,
}

/// The body and placement of a block about to be signed.
pub struct BlockTemplate {
    pub height: u64,
    pub parent: Hash,
    pub slot: u64,
    pub timestamp_ms: u64,
    pub txs: Vec<Transaction>,
    pub votes: Vec<GovVote>,
}

impl Block {
    pub fn new_signed(kp: &Keypair, t: BlockTemplate) -> Self {
        let header = BlockHeader {
            height: t.height,
            parent: t.parent,
            slot: t.slot,
            timestamp_ms: t.timestamp_ms,
            tx_root: tx_root(&t.txs),
            gov_root: gov_root(&t.votes),
            proposer: kp.address(),
        };
        let signature = kp.sign(&header.signing_bytes());
        Block {
            header,
            txs: t.txs,
            votes: t.votes,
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

pub fn tx_root(txs: &[Transaction]) -> Hash {
    merkle_root(txs.iter().map(|t| t.id()).collect())
}

pub fn gov_root(votes: &[GovVote]) -> Hash {
    merkle_root(votes.iter().map(|v| v.id()).collect())
}

/// Binary Merkle root over ids. An odd node is paired with itself; the
/// empty list hashes to `Hash::ZERO`. Leaves and inner nodes carry
/// different prefixes so a leaf can never pose as an inner node.
pub fn merkle_root(ids: Vec<Hash>) -> Hash {
    if ids.is_empty() {
        return Hash::ZERO;
    }
    let mut level: Vec<Hash> = ids
        .iter()
        .map(|id| {
            let mut b = vec![0u8];
            b.extend_from_slice(&id.0);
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
    use crate::governance::GovAction;

    fn template(txs: Vec<Transaction>, votes: Vec<GovVote>) -> BlockTemplate {
        BlockTemplate {
            height: 1,
            parent: Hash::ZERO,
            slot: 1,
            timestamp_ms: 1000,
            txs,
            votes,
        }
    }

    #[test]
    fn merkle_root_depends_on_order_and_content() {
        let a = Keypair::insecure_from_label("a");
        let to = Keypair::insecure_from_label("b").address();
        let t1 = Transaction::new_signed(&a, to, 1, 1, 0);
        let t2 = Transaction::new_signed(&a, to, 2, 1, 1);
        let t3 = Transaction::new_signed(&a, to, 3, 1, 2);
        assert_eq!(tx_root(&[]), Hash::ZERO);
        assert_ne!(
            tx_root(&[t1.clone(), t2.clone()]),
            tx_root(&[t2.clone(), t1.clone()])
        );
        assert_ne!(tx_root(&[t1.clone(), t2.clone()]), tx_root(&[t1, t2, t3]));
    }

    #[test]
    fn block_signature_covers_header() {
        let v = Keypair::insecure_from_label("validator");
        let vote = GovVote::new_signed(&v, GovAction::SetFeeFloor { floor: 3 }, 5);
        let mut b = Block::new_signed(&v, template(vec![], vec![vote]));
        assert!(b.verify_signature().is_ok());
        assert_ne!(b.header.gov_root, Hash::ZERO);
        b.header.slot += 1;
        assert!(b.verify_signature().is_err());
    }

    #[test]
    fn json_without_votes_field_still_parses() {
        let v = Keypair::insecure_from_label("validator");
        let b = Block::new_signed(&v, template(vec![], vec![]));
        let mut json: serde_json::Value = serde_json::to_value(&b).unwrap();
        json.as_object_mut().unwrap().remove("votes");
        let back: Block = serde_json::from_value(json).unwrap();
        assert_eq!(back, b);
    }
}
