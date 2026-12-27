//! Checkpoint finality, stage 3: a quorum certificate over the ordered prefix.
//!
//! Every `K` ordered vertices a checkpoint is made at height `h` (a multiple of
//! `K`), over the digest of the first `h` ordered ids. A validator signs
//! `(h, digest)` once it has computed that digest itself. A quorum of
//! signatures on one `(h, digest)` is a [`Cert`]: the prefix up to `h` is
//! `FINAL`.
//!
//! Safety rests on one rule: a validator never signs two digests at the same
//! height. Two certificates at one height would need two quorums of size
//! `n - f`. Their overlap is at least `n - 2f >= f + 1`, so it holds an honest
//! validator, and that validator signed both digests. That is impossible.
//!
//! Liveness. The digest is the prefix of the ordered DAG, which every honest
//! node computes the same way, so no leader picks a value and there is nothing
//! for a view change to replace. What can stall a checkpoint is a missing
//! quorum of up-to-date signers. That is handled by signing from `tick`, by
//! rebroadcasting held votes and certificates, and by a node that is behind
//! adopting a certificate from a peer. Tests cover a crashed node and a partition
//! that heals (gossip.rs).
//!
//! This is not PBFT's three-phase protocol. There is no pre-prepare or commit
//! phase and no view change. Those are needed once a leader proposes a value
//! that can be wrong, such as an execution state root or a block; this module
//! does not have that yet.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::consensus::ValidatorSet;
use crate::crypto::{Address, Hash, Keypair};
use crate::dag::quorum;

const CHECKPOINT_DOMAIN: &[u8] = b"agentnet/dag/checkpoint/v1";

/// Start of the prefix digest chain.
pub fn chain_start() -> Hash {
    Hash::digest(b"agentnet/dag/prefix/v1")
}

/// Extends the chain by one ordered id. Appending is O(1), so a node can
/// checkpoint as its order grows without rescanning the prefix.
pub fn chain_extend(acc: &Hash, id: &Hash) -> Hash {
    let mut buf = [0u8; 64];
    buf[..32].copy_from_slice(&acc.0);
    buf[32..].copy_from_slice(&id.0);
    Hash::digest(&buf)
}

/// Digest of the ordered prefix: chained over the ids, so it commits to the order.
pub fn prefix_digest(ids: &[Hash]) -> Hash {
    ids.iter()
        .fold(chain_start(), |acc, id| chain_extend(&acc, id))
}

/// Bytes a validator signs for a checkpoint.
pub fn checkpoint_bytes(height: u64, digest: &Hash) -> Vec<u8> {
    let mut out = Vec::with_capacity(CHECKPOINT_DOMAIN.len() + 8 + 32);
    out.extend_from_slice(CHECKPOINT_DOMAIN);
    out.extend_from_slice(&height.to_be_bytes());
    out.extend_from_slice(&digest.0);
    out
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Vote {
    pub height: u64,
    pub digest: Hash,
    pub signer: Address,
    pub signature: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cert {
    pub height: u64,
    pub digest: Hash,
    pub signers: Vec<(Address, Vec<u8>)>,
}

impl Cert {
    /// Distinct validators, valid signatures on this checkpoint, at least a quorum.
    pub fn verify(&self, set: &ValidatorSet) -> bool {
        let msg = checkpoint_bytes(self.height, &self.digest);
        let mut seen = std::collections::BTreeSet::new();
        for (addr, sig) in &self.signers {
            if !set.contains(addr) || !seen.insert(*addr) || addr.verify(&msg, sig).is_err() {
                return false;
            }
        }
        seen.len() >= quorum(set.len())
    }
}

/// A quorum certificate whose digest differs from the one this node computed
/// for the same height. With at most `f` faulty validators an honest quorum
/// cannot certify a wrong digest, so this points at a bug or a bad restore on
/// this node (or on more than `f` others): continuing would build on a
/// prefix the network does not share.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mismatch {
    pub height: u64,
    pub local: Hash,
    pub certified: Hash,
}

#[derive(Debug, Default)]
pub struct Finality {
    set: Option<ValidatorSet>,
    me: Option<Address>,
    /// The one digest this node signed at each height.
    signed: BTreeMap<u64, Hash>,
    /// This node's own votes, kept so they can be re-sent until certified.
    mine: BTreeMap<u64, Vote>,
    votes: BTreeMap<(u64, Hash), BTreeMap<Address, Vec<u8>>>,
    certs: BTreeMap<u64, Cert>,
    /// Certificates accepted since the last [`Finality::take_fresh`], for storing.
    fresh: Vec<Cert>,
    /// Own votes signed but not yet on disk. While any is here, a node that
    /// keeps a data dir sends no checkpoint message: see [`Finality::take_unsaved`].
    unsaved: Vec<Vote>,
    /// Digests this node computed itself at checkpoint heights, to compare
    /// with certificates from peers.
    local: BTreeMap<u64, Hash>,
    /// The first certificate found to disagree with the local digest. Once
    /// set, the node must stop ordering: see [`Finality::mismatch`].
    mismatch: Option<Mismatch>,
    /// How many certificates disagreed with the local digest.
    mismatches: u64,
    /// Times this node computed a digest different from one it signed at the
    /// same height (for example after a restart that ordered differently).
    /// It refused to sign; a non-zero count means a bug or a bad restore.
    conflicts: u64,
    /// Lowest height still held. Heights below it were pruned after a snapshot
    /// and are neither signed nor accepted again.
    floor: u64,
}

impl Finality {
    pub fn new(set: ValidatorSet, me: Address) -> Self {
        Finality {
            set: Some(set),
            me: Some(me),
            ..Default::default()
        }
    }

    fn set(&self) -> &ValidatorSet {
        self.set
            .as_ref()
            .expect("Finality::new sets the validator set")
    }

    /// Certificates accepted since the last call, oldest first. Certificates restored
    /// at start are not included.
    pub fn take_fresh(&mut self) -> Vec<Cert> {
        std::mem::take(&mut self.fresh)
    }

    /// Own votes signed since the last call, for storing before any of them
    /// is sent. If storing fails, hand them back with
    /// [`Finality::requeue_unsaved`]: until they are stored, the node must
    /// send no checkpoint vote or certificate.
    pub fn take_unsaved(&mut self) -> Vec<Vote> {
        std::mem::take(&mut self.unsaved)
    }

    /// Puts back own votes that could not be stored.
    pub fn requeue_unsaved(&mut self, mut votes: Vec<Vote>) {
        votes.append(&mut self.unsaved);
        self.unsaved = votes;
    }

    /// Whether an own vote is signed but not yet stored.
    pub fn has_unsaved(&self) -> bool {
        !self.unsaved.is_empty()
    }

    /// Own votes held, lowest height first, for rewriting the stored list
    /// after a prune.
    pub fn own_votes(&self) -> Vec<Vote> {
        self.mine.values().cloned().collect()
    }

    /// Puts back an own vote stored before a restart, so this node never
    /// signs another digest at its height. Returns false for a vote below the
    /// floor, by another signer, or with a bad signature.
    pub fn restore_own_vote(&mut self, vote: Vote) -> bool {
        if vote.height < self.floor
            || vote.signer != self.me()
            || vote
                .signer
                .verify(
                    &checkpoint_bytes(vote.height, &vote.digest),
                    &vote.signature,
                )
                .is_err()
        {
            return false;
        }
        self.signed.entry(vote.height).or_insert(vote.digest);
        self.mine.entry(vote.height).or_insert(vote);
        true
    }

    /// The digest this node signed at `height`, if any.
    pub fn signed_at(&self, height: u64) -> Option<Hash> {
        self.signed.get(&height).copied()
    }

    /// See the `conflicts` field.
    pub fn conflicts(&self) -> u64 {
        self.conflicts
    }

    /// Records the digest this node computed at a checkpoint height. Fails if
    /// a certificate held for that height certifies another digest; the
    /// mismatch is kept and the caller must stop ordering.
    pub fn note_local(&mut self, height: u64, digest: Hash) -> Result<(), Mismatch> {
        if height < self.floor {
            return Ok(());
        }
        self.local.insert(height, digest);
        match self.certs.get(&height) {
            Some(c) if c.digest != digest => {
                let m = Mismatch {
                    height,
                    local: digest,
                    certified: c.digest,
                };
                // the certificate is not FINAL for this node
                self.certs.remove(&height);
                self.record_mismatch(m.clone());
                Err(m)
            }
            _ => Ok(()),
        }
    }

    fn record_mismatch(&mut self, m: Mismatch) {
        self.mismatches += 1;
        if self.mismatch.is_none() {
            self.mismatch = Some(m);
        }
    }

    /// The first certificate that disagreed with this node's own digest. Set
    /// means fail-stop: order nothing more, sign nothing more.
    pub fn mismatch(&self) -> Option<&Mismatch> {
        self.mismatch.as_ref()
    }

    /// How many certificates disagreed with this node's own digest
    /// (metric `finality_digest_mismatch`).
    pub fn mismatches(&self) -> u64 {
        self.mismatches
    }

    /// Drops the signed digests, votes and certificates below `height`, and
    /// refuses heights below it from now on. The certificate at `height` is kept.
    pub fn prune_below(&mut self, height: u64) {
        self.floor = self.floor.max(height);
        self.signed.retain(|h, _| *h >= height);
        self.mine.retain(|h, _| *h >= height);
        self.unsaved.retain(|v| v.height >= height);
        self.local.retain(|h, _| *h >= height);
        self.votes.retain(|(h, _), _| *h >= height);
        self.certs.retain(|h, _| *h >= height);
    }

    /// Signs `(height, digest)`, unless this node already signed a digest at
    /// that height. A different digest at a signed height is refused and
    /// counted in [`Finality::conflicts`].
    pub fn sign(&mut self, kp: &Keypair, height: u64, digest: Hash) -> Option<Vote> {
        if height < self.floor {
            return None;
        }
        if let Some(prev) = self.signed.get(&height) {
            if *prev != digest {
                self.conflicts += 1;
            }
            return None;
        }
        self.signed.insert(height, digest);
        let signature = kp.sign(&checkpoint_bytes(height, &digest));
        let vote = Vote {
            height,
            digest,
            signer: kp.address(),
            signature,
        };
        self.mine.insert(height, vote.clone());
        self.unsaved.push(vote.clone());
        Some(vote)
    }

    /// Returns the own vote for a height that is not certified yet, for re-sending.
    pub fn pending_own_votes(&self) -> Vec<Vote> {
        self.mine
            .iter()
            .filter(|(h, _)| !self.certs.contains_key(h))
            .map(|(_, v)| v.clone())
            .collect()
    }

    /// Records a vote. Returns the certificate if this vote completes a quorum.
    pub fn add_vote(&mut self, vote: Vote) -> Option<Cert> {
        if vote.height < self.floor
            || !self.set().contains(&vote.signer)
            || vote
                .signer
                .verify(
                    &checkpoint_bytes(vote.height, &vote.digest),
                    &vote.signature,
                )
                .is_err()
            || self.certs.contains_key(&vote.height)
        {
            return None;
        }
        let need = quorum(self.set().len());
        let entry = self.votes.entry((vote.height, vote.digest)).or_default();
        entry.insert(vote.signer, vote.signature);
        if entry.len() < need {
            return None;
        }
        let cert = Cert {
            height: vote.height,
            digest: vote.digest,
            signers: entry.iter().map(|(a, s)| (*a, s.clone())).collect(),
        };
        self.add_cert(cert.clone());
        Some(cert)
    }

    /// Accepts a certificate from a peer if it verifies. Returns true if it was new.
    pub fn add_cert(&mut self, cert: Cert) -> bool {
        if !self.store_cert(cert.clone()) {
            return false;
        }
        self.fresh.push(cert);
        true
    }

    /// Puts back a certificate stored before a restart. It is not queued for storing again.
    pub fn restore_cert(&mut self, cert: Cert) -> bool {
        self.store_cert(cert)
    }

    /// Keeps a verified certificate. One for a height this node has computed
    /// must carry the same digest; otherwise it is refused, counted and kept
    /// as the mismatch (fail-stop). One for a height not computed yet is kept
    /// as FINAL, as a node that is behind adopts it, and is checked by
    /// [`Finality::note_local`] once this node gets there.
    fn store_cert(&mut self, cert: Cert) -> bool {
        if cert.height < self.floor
            || self.certs.contains_key(&cert.height)
            || !cert.verify(self.set())
        {
            return false;
        }
        if let Some(local) = self.local.get(&cert.height) {
            if *local != cert.digest {
                self.record_mismatch(Mismatch {
                    height: cert.height,
                    local: *local,
                    certified: cert.digest,
                });
                return false;
            }
        }
        self.certs.insert(cert.height, cert);
        true
    }

    /// Highest certified height; the prefix up to it is FINAL. Zero if none.
    pub fn final_height(&self) -> u64 {
        self.certs.keys().next_back().copied().unwrap_or(0)
    }

    pub fn cert(&self, height: u64) -> Option<&Cert> {
        self.certs.get(&height)
    }

    pub fn me(&self) -> Address {
        self.me.expect("Finality::new sets the local address")
    }

    /// Certificates held, for re-sending to peers that may have missed them.
    pub fn certs(&self) -> impl Iterator<Item = &Cert> {
        self.certs.values()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(n: usize) -> Vec<Keypair> {
        (0..n)
            .map(|i| Keypair::insecure_from_label(&format!("v{i}")))
            .collect()
    }

    fn set_of(kps: &[Keypair]) -> ValidatorSet {
        ValidatorSet::new(kps.iter().map(|k| k.address()).collect()).unwrap()
    }

    #[test]
    fn a_quorum_of_votes_makes_a_final_certificate() {
        let kps = keys(4);
        let set = set_of(&kps);
        let d = prefix_digest(&[Hash::digest(b"a"), Hash::digest(b"b")]);
        let mut fin = Finality::new(set, kps[0].address());
        let mut cert = None;
        for kp in kps.iter().take(3) {
            let mut other = Finality::new(set_of(&kps), kp.address());
            let v = other.sign(kp, 4, d).unwrap();
            cert = fin.add_vote(v);
        }
        let cert = cert.expect("three of four votes are a quorum");
        assert!(cert.verify(&set_of(&kps)));
        assert_eq!(fin.final_height(), 4);
    }

    #[test]
    fn a_validator_signs_only_one_digest_per_height() {
        let kps = keys(4);
        let mut fin = Finality::new(set_of(&kps), kps[0].address());
        let d1 = Hash::digest(b"one");
        let d2 = Hash::digest(b"two");
        assert!(fin.sign(&kps[0], 8, d1).is_some());
        assert!(
            fin.sign(&kps[0], 8, d2).is_none(),
            "no second digest at the same height"
        );
        assert!(
            fin.sign(&kps[0], 8, d1).is_none(),
            "and no repeat of the first"
        );
        assert!(
            fin.sign(&kps[0], 12, d2).is_some(),
            "other heights are free"
        );
    }

    #[test]
    fn conflicting_checkpoints_cannot_both_certify_with_honest_signers() {
        // n=4, f=1. Honest v0,v1,v2 sign d1 once each. Byzantine v3 signs both.
        let kps = keys(4);
        let set = set_of(&kps);
        let d1 = Hash::digest(b"honest prefix");
        let d2 = Hash::digest(b"forked prefix");
        let mut feed = Finality::new(set.clone(), kps[0].address());
        for kp in kps.iter().take(3) {
            let mut signer = Finality::new(set.clone(), kp.address());
            let v = signer.sign(kp, 4, d1).unwrap();
            feed.add_vote(v);
        }
        // the Byzantine validator signs d2; the honest ones refuse it
        let byz = &kps[3];
        let mut for_d2 = Finality::new(set.clone(), byz.address());
        let v = for_d2.sign(byz, 4, d2).unwrap();
        assert_eq!(feed.add_vote(v), None);
        assert_eq!(feed.cert(4).unwrap().digest, d1);
        // a certificate for d2 would need 3 signers; it has 1
        let fake = Cert {
            height: 4,
            digest: d2,
            signers: vec![(byz.address(), byz.sign(&checkpoint_bytes(4, &d2)))],
        };
        assert!(!fake.verify(&set));
    }

    #[test]
    fn a_certificate_with_a_bad_or_duplicate_signer_is_rejected() {
        let kps = keys(4);
        let set = set_of(&kps);
        let d = Hash::digest(b"d");
        let msg = checkpoint_bytes(4, &d);
        let s = |k: &Keypair| (k.address(), k.sign(&msg));
        assert!(Cert {
            height: 4,
            digest: d,
            signers: vec![s(&kps[0]), s(&kps[1]), s(&kps[2])]
        }
        .verify(&set));
        assert!(!Cert {
            height: 4,
            digest: d,
            signers: vec![s(&kps[0]), s(&kps[0]), s(&kps[2])]
        }
        .verify(&set));
        let wrong_height = Cert {
            height: 8,
            digest: d,
            signers: vec![s(&kps[0]), s(&kps[1]), s(&kps[2])],
        };
        assert!(
            !wrong_height.verify(&set),
            "a signature for height 4 does not stand for height 8"
        );
    }

    /// R5: a vote signed before a restart is restored, and the node refuses
    /// a different digest at that height afterwards.
    #[test]
    fn a_restored_vote_blocks_a_second_digest_at_its_height() {
        let kps = keys(4);
        let me = &kps[0];
        let mut before = Finality::new(set_of(&kps), me.address());
        let d1 = Hash::digest(b"order one");
        let d2 = Hash::digest(b"order two");
        let vote = before.sign(me, 8, d1).unwrap();
        assert!(before.has_unsaved(), "signed, not stored yet");
        let stored = before.take_unsaved();
        assert_eq!(stored, vec![vote.clone()]);
        assert!(!before.has_unsaved());

        // restart: a fresh Finality, the stored vote put back
        let mut after = Finality::new(set_of(&kps), me.address());
        assert!(after.restore_own_vote(stored[0].clone()));
        assert_eq!(after.signed_at(8), Some(d1));
        assert_eq!(after.sign(me, 8, d2), None, "a second digest at height 8");
        assert_eq!(after.conflicts(), 1, "the refusal is reported");
        assert_eq!(
            after.sign(me, 8, d1),
            None,
            "and the same one is not signed twice"
        );
        assert_eq!(after.conflicts(), 1);
        assert_eq!(
            after.pending_own_votes(),
            vec![vote],
            "the old vote is re-sent"
        );
        // another signer's vote, or a forged one, is not restored
        let theirs = Finality::new(set_of(&kps), kps[1].address())
            .sign(&kps[1], 9, d1)
            .unwrap();
        assert!(!after.restore_own_vote(theirs));
        let mut forged = after.own_votes()[0].clone();
        forged.digest = d2;
        assert!(!Finality::new(set_of(&kps), me.address()).restore_own_vote(forged));
    }

    #[test]
    fn requeued_votes_stay_unsent_and_prune_cuts_them() {
        let kps = keys(4);
        let me = &kps[0];
        let mut f = Finality::new(set_of(&kps), me.address());
        f.sign(me, 8, Hash::digest(b"a")).unwrap();
        f.sign(me, 16, Hash::digest(b"b")).unwrap();
        let votes = f.take_unsaved();
        f.requeue_unsaved(votes); // storing failed
        assert!(f.has_unsaved());
        f.prune_below(16);
        assert_eq!(
            f.take_unsaved().len(),
            1,
            "the vote below the floor is gone"
        );
        assert_eq!(f.own_votes().len(), 1);
        assert_eq!(f.own_votes()[0].height, 16);
        assert!(
            !f.restore_own_vote(
                Finality::new(set_of(&kps), me.address())
                    .sign(me, 8, Hash::digest(b"a"))
                    .unwrap()
            ),
            "below the floor"
        );
    }

    /// R6: a certificate with a valid quorum but another digest than the one
    /// this node computed is not FINAL, is counted, and stops the node.
    #[test]
    fn a_certificate_for_another_digest_is_refused_and_stops_the_node() {
        let kps = keys(4);
        let set = set_of(&kps);
        let ours = Hash::digest(b"our prefix");
        let theirs = Hash::digest(b"their prefix");
        let mut fin = Finality::new(set.clone(), kps[0].address());
        fin.note_local(8, ours).unwrap();
        let cert = Cert {
            height: 8,
            digest: theirs,
            signers: kps[1..]
                .iter()
                .map(|k| (k.address(), k.sign(&checkpoint_bytes(8, &theirs))))
                .collect(),
        };
        assert!(cert.verify(&set), "a full quorum of valid signatures");
        assert!(!fin.add_cert(cert));
        assert_eq!(fin.final_height(), 0);
        assert_eq!(fin.mismatches(), 1);
        assert_eq!(
            fin.mismatch(),
            Some(&Mismatch {
                height: 8,
                local: ours,
                certified: theirs
            })
        );
        assert!(fin.take_fresh().is_empty(), "nothing to store as FINAL");
    }

    #[test]
    fn a_certificate_ahead_of_the_node_is_checked_when_it_gets_there() {
        let kps = keys(4);
        let set = set_of(&kps);
        let good = Hash::digest(b"good");
        let bad = Hash::digest(b"bad");
        let cert_for = |h: u64, d: Hash| Cert {
            height: h,
            digest: d,
            signers: kps[1..]
                .iter()
                .map(|k| (k.address(), k.sign(&checkpoint_bytes(h, &d))))
                .collect(),
        };
        // kept while the node is behind, and fine once it agrees
        let mut fin = Finality::new(set.clone(), kps[0].address());
        assert!(fin.add_cert(cert_for(8, good)));
        assert_eq!(fin.final_height(), 8);
        assert_eq!(fin.note_local(8, good), Ok(()));
        assert!(fin.mismatch().is_none());
        // kept while behind, then found wrong: dropped and fail-stop
        assert!(fin.add_cert(cert_for(12, bad)));
        let m = fin.note_local(12, good).unwrap_err();
        assert_eq!((m.local, m.certified), (good, bad));
        assert_eq!(fin.final_height(), 8, "the wrong certificate is not FINAL");
        assert_eq!(fin.mismatches(), 1);
    }
}
