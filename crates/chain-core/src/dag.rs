//! DAG ordering, phase 1: vertices, a validated store, and a Bullshark-style
//! commit rule. This module is pure: no networking, no timers, no storage.
//!
//! What it does:
//! - A [`Vertex`] is a signed reference to `2f+1` vertices of the previous
//!   round, plus a payload digest. Its id is the digest of its signed content.
//! - [`Dag`] accepts vertices only when they are well formed, signed by a
//!   validator, and point at known parents. Two different vertices by the same
//!   author in the same round are equivocation: the second is refused and the
//!   pair is kept as evidence.
//! - [`Dag::order`] turns the DAG into one sequence. The leader of round `r` is
//!   `validators[r % n]` (the same schedule as the PoA chain). Its vertex is an
//!   anchor, committed once `f+1` vertices of round `r+1` point at it. Round `r`
//!   is decided only when round `r+1` already holds a quorum, so the decision
//!   does not change as later vertices arrive.
//!
//! What it does not do yet (phase 2 and later):
//! - Reliable broadcast of vertices between nodes, and availability
//!   certificates. A caller must supply the same vertices to every node.
//! - The safety proof for this commit rule under asynchrony. The rule is the
//!   simplified Bullshark one; it is tested here, not proven.
//! - PBFT checkpoints for `FINAL` finality. Ordering stops at `ORDERED`.
//!
//! Quorum: with `n` validators, `f = (n-1)/3` and `quorum = n - f`. For n = 4
//! that is 3, for n = 3 it is 3 (no fault tolerance, as `n >= 3f+1` requires).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::consensus::ValidatorSet;
use crate::crypto::{Address, Hash, Keypair};

const VERTEX_DOMAIN: &[u8] = b"agentnet/dag/vertex/v1";

#[derive(Debug, Error, PartialEq, Eq)]
pub enum DagError {
    #[error("author is not in the validator set")]
    UnknownAuthor,
    #[error("signature does not verify")]
    BadSignature,
    #[error("parents must be sorted and distinct")]
    NonCanonicalParents,
    #[error("round {0} needs parents, round 0 must have none")]
    BadParentCount(u64),
    #[error("parent {0} is not in the DAG yet")]
    MissingParent(Hash),
    #[error("parent {0} is not from the previous round")]
    WrongParentRound(Hash),
    #[error("only {got} distinct parents; a quorum of {need} is required")]
    TooFewParents { got: usize, need: usize },
    #[error("equivocation: author already has a different vertex for this round")]
    Equivocation,
    #[error("round {0} is below the pruned floor")]
    Pruned(u64),
}

/// A vertex: one validator's proposal for one round.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Vertex {
    pub round: u64,
    pub author: Address,
    /// Sorted, distinct ids of vertices from round `round - 1`.
    pub parents: Vec<Hash>,
    /// Digest of the transactions this vertex carries.
    pub payload: Hash,
    pub signature: Vec<u8>,
}

impl Vertex {
    /// Canonical bytes that the signature covers. The id is their digest.
    pub fn signing_bytes(
        round: u64,
        author: &Address,
        parents: &[Hash],
        payload: &Hash,
    ) -> Vec<u8> {
        let mut out =
            Vec::with_capacity(VERTEX_DOMAIN.len() + 8 + 32 + 4 + 32 * parents.len() + 32);
        out.extend_from_slice(VERTEX_DOMAIN);
        out.extend_from_slice(&round.to_be_bytes());
        out.extend_from_slice(&author.0);
        out.extend_from_slice(&(parents.len() as u32).to_be_bytes());
        for p in parents {
            out.extend_from_slice(&p.0);
        }
        out.extend_from_slice(&payload.0);
        out
    }

    /// Build and sign a vertex. Parents are sorted and de-duplicated here.
    pub fn sign(kp: &Keypair, round: u64, mut parents: Vec<Hash>, payload: Hash) -> Self {
        parents.sort();
        parents.dedup();
        let author = kp.address();
        let signature = kp.sign(&Self::signing_bytes(round, &author, &parents, &payload));
        Vertex {
            round,
            author,
            parents,
            payload,
            signature,
        }
    }

    /// The vertex id: digest of the signed content (the signature is not part of it).
    pub fn id(&self) -> Hash {
        Hash::digest(&Self::signing_bytes(
            self.round,
            &self.author,
            &self.parents,
            &self.payload,
        ))
    }

    /// Checks the signature and the canonical form of the parents.
    pub fn verify_signature(&self) -> Result<(), DagError> {
        let msg = Self::signing_bytes(self.round, &self.author, &self.parents, &self.payload);
        self.author
            .verify(&msg, &self.signature)
            .map_err(|_| DagError::BadSignature)
    }
}

/// Two conflicting vertices by the same author in the same round.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Equivocation {
    pub round: u64,
    pub author: Address,
    pub kept: Hash,
    pub refused: Hash,
}

/// Quorum size for `n` validators: `n - floor((n-1)/3)`.
pub fn quorum(n: usize) -> usize {
    n - (n.saturating_sub(1)) / 3
}

/// Maximum faulty validators tolerated for `n` validators.
pub fn max_faulty(n: usize) -> usize {
    (n.saturating_sub(1)) / 3
}

#[derive(Debug)]
pub struct Dag {
    validators: ValidatorSet,
    vertices: BTreeMap<Hash, Vertex>,
    /// (round, author) -> the one vertex id accepted for that slot.
    slots: BTreeMap<(u64, Address), Hash>,
    /// round -> ids of vertices in that round.
    rounds: BTreeMap<u64, Vec<Hash>>,
    evidence: Vec<Equivocation>,
    /// The ordered ids from position `base` on. Ids before `base` were cut away
    /// after a checkpoint (see [`Dag::trim_ordered`]).
    ordered: Vec<Hash>,
    /// Number of ordered ids before `ordered[0]`.
    base: usize,
    /// Ids of ordered vertices that are still held. Ordering never adds an id twice.
    ordered_set: BTreeSet<Hash>,
    /// Ids with an availability certificate (see `gossip`). Certification can
    /// arrive before the vertex, so this set is independent of `vertices`.
    certified: BTreeSet<Hash>,
    /// Lowest round still held. Rounds below it were pruned once fully ordered.
    /// Parents of a vertex in this round are not held, and that is accepted.
    floor: u64,
}

impl Dag {
    pub fn new(validators: ValidatorSet) -> Self {
        Dag {
            validators,
            vertices: BTreeMap::new(),
            slots: BTreeMap::new(),
            rounds: BTreeMap::new(),
            evidence: Vec::new(),
            ordered: Vec::new(),
            base: 0,
            ordered_set: BTreeSet::new(),
            certified: BTreeSet::new(),
            floor: 0,
        }
    }

    /// Lowest round still held.
    pub fn floor(&self) -> u64 {
        self.floor
    }

    /// Highest round still held.
    pub fn top_round(&self) -> Option<u64> {
        self.rounds.keys().next_back().copied()
    }

    /// True when every vertex held for `round` is already ordered (also true for a round with none).
    pub fn round_ordered(&self, round: u64) -> bool {
        self.round_ids(round)
            .iter()
            .all(|id| self.ordered_set.contains(id))
    }

    /// Ids of ordered vertices that are still held.
    pub fn ordered_held(&self) -> impl Iterator<Item = &Hash> {
        self.ordered_set.iter()
    }

    /// Held vertices, parents before children (round order, then insertion order).
    pub fn in_round_order(&self) -> impl Iterator<Item = &Vertex> {
        self.rounds
            .values()
            .flatten()
            .filter_map(|id| self.vertices.get(id))
    }

    /// Total ordered ids so far, including those cut away after a checkpoint.
    pub fn ordered_len(&self) -> usize {
        self.base + self.ordered.len()
    }

    /// Number of ordered ids before the held tail.
    pub fn base(&self) -> usize {
        self.base
    }

    /// The ordered id at global position `i`, which must be at or past `base`.
    pub fn ordered_at(&self, i: usize) -> Hash {
        self.ordered[i - self.base]
    }

    /// The held ordered ids from global position `i` on, which must be at or past `base`.
    pub fn ordered_from(&self, i: usize) -> &[Hash] {
        &self.ordered[i - self.base..]
    }

    /// Cuts the ordered ids before global position `upto`, so they are no longer held.
    pub fn trim_ordered(&mut self, upto: usize) {
        assert!(
            upto >= self.base && upto <= self.ordered_len(),
            "trim outside the ordered sequence"
        );
        self.ordered.drain(..upto - self.base);
        self.base = upto;
    }

    /// Drops every held vertex of a round below `floor`, with its slots, certification
    /// and ordered marks. Returns the removed ids. The caller must have ordered them
    /// already and must first record what is needed to continue ordering.
    pub fn prune_below(&mut self, floor: u64) -> Vec<Hash> {
        let doomed: Vec<u64> = self.rounds.range(..floor).map(|(r, _)| *r).collect();
        let mut removed = Vec::new();
        for r in doomed {
            for id in self.rounds.remove(&r).unwrap_or_default() {
                self.vertices.remove(&id);
                self.certified.remove(&id);
                self.ordered_set.remove(&id);
                removed.push(id);
            }
        }
        self.slots.retain(|(r, _), _| *r >= floor);
        self.floor = self.floor.max(floor);
        removed
    }

    /// Sets the state of a restored DAG: the ordered tail that starts at `base`,
    /// the floor, and the marks of the ordered ids still held. Call before vertices are restored.
    pub fn restore_order(
        &mut self,
        base: usize,
        floor: u64,
        tail: Vec<Hash>,
        held_ordered: Vec<Hash>,
    ) {
        self.base = base;
        self.floor = floor;
        self.ordered = tail;
        self.ordered_set = held_ordered.into_iter().collect();
        self.ordered_set.extend(self.ordered.iter().copied());
    }

    pub fn validators(&self) -> &ValidatorSet {
        &self.validators
    }

    /// Stored vertices written by `author`, in round order.
    pub fn vertices_of(&self, author: Address) -> impl Iterator<Item = &Vertex> {
        self.vertices.values().filter(move |v| v.author == author)
    }

    /// Ids of the vertices stored for `round`, in insertion order (may include equivocations).
    pub fn round_ids(&self, round: u64) -> &[Hash] {
        self.rounds.get(&round).map(Vec::as_slice).unwrap_or(&[])
    }

    pub fn contains(&self, id: &Hash) -> bool {
        self.vertices.contains_key(id)
    }

    pub fn len(&self) -> usize {
        self.vertices.len()
    }

    pub fn is_empty(&self) -> bool {
        self.vertices.is_empty()
    }

    pub fn get(&self, id: &Hash) -> Option<&Vertex> {
        self.vertices.get(id)
    }

    /// Records that `id` has an availability certificate. Only certified vertices
    /// whose parents are also eligible take part in ordering.
    pub fn certify(&mut self, id: Hash) {
        self.certified.insert(id);
    }

    pub fn is_certified(&self, id: &Hash) -> bool {
        self.certified.contains(id)
    }

    /// Vertices that may be ordered: certified, with every parent eligible too.
    /// A vertex needs its whole causal past certified, so an uncertified ancestor
    /// stops everything above it. Computed round by round, so parents come first.
    fn eligible(&self) -> BTreeSet<Hash> {
        let mut out = BTreeSet::new();
        for ids in self.rounds.values() {
            for id in ids {
                let v = &self.vertices[id];
                // a parent missing from the lowest held round was pruned after it was ordered
                let parent_ok = |p: &Hash| {
                    out.contains(p) || (v.round == self.floor && !self.vertices.contains_key(p))
                };
                if self.certified.contains(id) && v.parents.iter().all(parent_ok) {
                    out.insert(*id);
                }
            }
        }
        out
    }

    pub fn evidence(&self) -> &[Equivocation] {
        &self.evidence
    }

    /// The committed sequence held, oldest first. Starts at [`Dag::base`]; without
    /// trimming it is the whole sequence.
    pub fn ordered(&self) -> &[Hash] {
        &self.ordered
    }

    /// Anchor leader of a round: the same rule as the PoA schedule.
    pub fn leader(&self, round: u64) -> Address {
        self.validators.proposer_for(round)
    }

    /// Adds a vertex. Returns `Ok(true)` if it was new, `Ok(false)` if the same
    /// vertex was already present, and an error if it is refused.
    pub fn insert(&mut self, v: Vertex) -> Result<bool, DagError> {
        if !self.validators.contains(&v.author) {
            return Err(DagError::UnknownAuthor);
        }
        v.verify_signature()?;
        if v.parents.windows(2).any(|w| w[0] >= w[1]) {
            return Err(DagError::NonCanonicalParents);
        }
        let id = v.id();
        if self.vertices.contains_key(&id) {
            return Ok(false);
        }
        if let Some(&kept) = self.slots.get(&(v.round, v.author)) {
            self.evidence.push(Equivocation {
                round: v.round,
                author: v.author,
                kept,
                refused: id,
            });
            return Err(DagError::Equivocation);
        }
        if v.round < self.floor {
            return Err(DagError::Pruned(v.round));
        }
        if v.round == 0 {
            if !v.parents.is_empty() {
                return Err(DagError::BadParentCount(0));
            }
        } else {
            if v.parents.is_empty() {
                return Err(DagError::BadParentCount(v.round));
            }
            for p in &v.parents {
                match self.vertices.get(p) {
                    Some(pv) if pv.round + 1 != v.round => {
                        return Err(DagError::WrongParentRound(*p))
                    }
                    Some(_) => {}
                    // the parents of the lowest held round were pruned once ordered
                    None if v.round == self.floor => {}
                    None => return Err(DagError::MissingParent(*p)),
                }
            }
            let need = quorum(self.validators.len());
            if v.parents.len() < need {
                return Err(DagError::TooFewParents {
                    got: v.parents.len(),
                    need,
                });
            }
        }
        self.slots.insert((v.round, v.author), id);
        self.rounds.entry(v.round).or_default().push(id);
        self.vertices.insert(id, v);
        Ok(true)
    }

    /// Orders the eligible DAG and returns the vertices newly appended.
    ///
    /// Anchors sit on even rounds only: the leader of round `r` (r even) is
    /// the anchor, and the votes are the eligible vertices of round `r+1` that
    /// name it as a parent. An anchor is *direct* once it has `f+1` votes. A
    /// direct anchor stays direct as the DAG grows, so this decision is final:
    /// no node can later reach a different verdict for it. Nothing is ever
    /// decided "skipped" by an absence of votes; an anchor that is not direct
    /// simply has not been decided yet.
    ///
    /// Output: each direct anchor, in round order, appends its causal history
    /// that is not yet ordered (sorted by round, author, id). Two facts make
    /// this a stable prefix. Any direct anchor `b` below a direct anchor `a`
    /// (at least two rounds lower) is in `a`'s causal history, because `a`'s
    /// history holds `n-f` vertices per round and `b`'s votes can't all lie
    /// outside it. So a node that has seen more anchors emits the same
    /// sequence, just further along.
    pub fn order(&mut self) -> Vec<Hash> {
        let n = self.validators.len();
        let need_votes = max_faulty(n) + 1;
        let eligible = self.eligible();
        let mut fresh = Vec::new();
        let even_rounds: Vec<u64> = self.rounds.keys().copied().filter(|r| r % 2 == 0).collect();
        for r in even_rounds {
            let Some(&anchor) = self.slots.get(&(r, self.leader(r))) else {
                continue;
            };
            if self.ordered_set.contains(&anchor) || !eligible.contains(&anchor) {
                continue;
            }
            let votes = self
                .rounds
                .get(&(r + 1))
                .into_iter()
                .flatten()
                .filter(|id| {
                    eligible.contains(*id)
                        && self.vertices[*id].parents.binary_search(&anchor).is_ok()
                })
                .count();
            if votes >= need_votes {
                fresh.extend(self.commit_history(anchor, &eligible));
            }
        }
        self.ordered.extend(fresh.iter().copied());
        fresh
    }

    fn commit_history(&mut self, anchor: Hash, eligible: &BTreeSet<Hash>) -> Vec<Hash> {
        let mut stack = vec![anchor];
        let mut seen = BTreeSet::new();
        let mut batch = Vec::new();
        while let Some(id) = stack.pop() {
            if self.ordered_set.contains(&id) || !eligible.contains(&id) || !seen.insert(id) {
                continue;
            }
            let v = &self.vertices[&id];
            stack.extend(v.parents.iter().copied());
            batch.push((v.round, v.author, id));
        }
        batch.sort();
        let ids: Vec<Hash> = batch.into_iter().map(|(_, _, id)| id).collect();
        self.ordered_set.extend(ids.iter().copied());
        ids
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

    fn dag_for(kps: &[Keypair]) -> Dag {
        let set = ValidatorSet::new(kps.iter().map(|k| k.address()).collect()).unwrap();
        Dag::new(set)
    }

    fn payload(round: u64, i: usize) -> Hash {
        Hash::digest(format!("tx-{round}-{i}").as_bytes())
    }

    /// Builds rounds `0..rounds`, every validator pointing at all of the previous round.
    fn full_dag(kps: &[Keypair], rounds: u64) -> Vec<Vertex> {
        let mut out = Vec::new();
        let mut prev: Vec<Hash> = Vec::new();
        for r in 0..rounds {
            let mut now = Vec::new();
            for (i, kp) in kps.iter().enumerate() {
                let v = Vertex::sign(kp, r, prev.clone(), payload(r, i));
                now.push(v.id());
                out.push(v);
            }
            prev = now;
        }
        out
    }

    /// Stores the vertices and certifies them, as the dissemination layer would.
    fn feed(dag: &mut Dag, vs: &[Vertex]) {
        for v in vs {
            assert_eq!(dag.insert(v.clone()), Ok(true), "round {} refused", v.round);
            dag.certify(v.id());
        }
    }

    #[test]
    fn uncertified_vertices_are_not_ordered() {
        let kps = keys(4);
        let vs = full_dag(&kps, 5);
        let mut dag = dag_for(&kps);
        for v in &vs {
            dag.insert(v.clone()).unwrap();
        }
        assert!(dag.order().is_empty(), "nothing is certified yet");
        for v in &vs {
            dag.certify(v.id());
        }
        assert_eq!(dag.order().len(), 9);
    }

    #[test]
    fn an_uncertified_ancestor_holds_back_everything_above_it() {
        let kps = keys(4);
        let vs = full_dag(&kps, 5);
        let mut dag = dag_for(&kps);
        for v in &vs {
            dag.insert(v.clone()).unwrap();
        }
        // certify everything except one round-0 vertex: every round-1 vertex
        // has that vertex as a parent, so round 1 is not eligible
        let hidden = vs[3].id();
        assert_eq!(vs[3].round, 0);
        for v in &vs {
            if v.id() != hidden {
                dag.certify(v.id());
            }
        }
        assert!(dag.order().is_empty());
        dag.certify(hidden);
        assert_eq!(dag.order().len(), 9);
    }

    #[test]
    fn quorum_and_faults_match_n_equals_3f_plus_1() {
        assert_eq!((quorum(4), max_faulty(4)), (3, 1));
        assert_eq!((quorum(7), max_faulty(7)), (5, 2));
        assert_eq!((quorum(3), max_faulty(3)), (3, 0));
        assert_eq!((quorum(14), max_faulty(14)), (10, 4));
    }

    #[test]
    fn signed_vertex_verifies_and_tampering_is_caught() {
        let kps = keys(4);
        let mut v = Vertex::sign(&kps[0], 0, vec![], payload(0, 0));
        assert_eq!(v.verify_signature(), Ok(()));
        v.payload = payload(0, 9);
        assert_eq!(v.verify_signature(), Err(DagError::BadSignature));
    }

    #[test]
    fn refuses_unknown_author_bad_parents_and_thin_quorums() {
        let kps = keys(4);
        let outsider = Keypair::insecure_from_label("eve");
        let mut dag = dag_for(&kps);
        let r0 = full_dag(&kps, 1);
        feed(&mut dag, &r0);

        let ghost = Vertex::sign(&outsider, 0, vec![], payload(0, 0));
        assert_eq!(dag.insert(ghost), Err(DagError::UnknownAuthor));

        let unknown_parent = Vertex::sign(&kps[0], 1, vec![Hash::digest(b"x")], payload(1, 0));
        assert!(matches!(
            dag.insert(unknown_parent),
            Err(DagError::MissingParent(_))
        ));

        let ids: Vec<Hash> = r0.iter().map(|v| v.id()).collect();
        let thin = Vertex::sign(&kps[0], 1, ids[..2].to_vec(), payload(1, 0));
        assert_eq!(
            dag.insert(thin),
            Err(DagError::TooFewParents { got: 2, need: 3 })
        );

        // signed over the unsorted list, so only the canonical-form check can refuse it
        let mut three = ids[..3].to_vec();
        three.sort();
        let unsorted_parents = vec![three[2], three[0], three[1]];
        let bytes = Vertex::signing_bytes(1, &kps[0].address(), &unsorted_parents, &payload(1, 0));
        let unsorted = Vertex {
            round: 1,
            author: kps[0].address(),
            parents: unsorted_parents,
            payload: payload(1, 0),
            signature: kps[0].sign(&bytes),
        };
        assert_eq!(dag.insert(unsorted), Err(DagError::NonCanonicalParents));
    }

    #[test]
    fn second_vertex_in_the_same_slot_is_equivocation_and_is_kept_as_evidence() {
        let kps = keys(4);
        let mut dag = dag_for(&kps);
        let a = Vertex::sign(&kps[1], 0, vec![], payload(0, 1));
        let b = Vertex::sign(&kps[1], 0, vec![], payload(0, 2));
        assert_eq!(dag.insert(a.clone()), Ok(true));
        assert_eq!(
            dag.insert(a.clone()),
            Ok(false),
            "same vertex twice is harmless"
        );
        assert_eq!(dag.insert(b.clone()), Err(DagError::Equivocation));
        assert_eq!(
            dag.evidence(),
            &[Equivocation {
                round: 0,
                author: kps[1].address(),
                kept: a.id(),
                refused: b.id(),
            }]
        );
        assert!(dag.get(&b.id()).is_none());
    }

    #[test]
    fn full_dag_commits_anchors_in_round_order() {
        let kps = keys(4);
        let vs = full_dag(&kps, 5);
        let mut dag = dag_for(&kps);
        feed(&mut dag, &vs);
        let out = dag.order();
        // Rounds 0..=3 are decided (round 4 has no round after it). Every anchor
        // commits, and each anchor's history is its own causal past: all of rounds
        // 0..=2 (12 vertices) plus the round-3 anchor itself. The other round-3
        // vertices are not in any anchor's past, so they wait for a later anchor.
        assert_eq!(out.len(), 9);
        assert_eq!(dag.ordered(), out.as_slice());
        assert!(
            dag.order().is_empty(),
            "nothing new until more rounds arrive"
        );
    }

    #[test]
    fn order_is_the_same_whatever_the_arrival_order() {
        let kps = keys(4);
        let vs = full_dag(&kps, 6);
        let mut reference = dag_for(&kps);
        feed(&mut reference, &vs);
        reference.order();
        let want = reference.ordered().to_vec();
        assert!(!want.is_empty());

        // reverse by round but keep parents before children: feed round by round, reversed inside
        let mut shuffled: Vec<Vertex> = Vec::new();
        for chunk in vs.chunks(4) {
            shuffled.extend(chunk.iter().rev().cloned());
        }
        let mut seeded = dag_for(&kps);
        feed(&mut seeded, &shuffled);
        seeded.order();
        assert_eq!(seeded.ordered(), want.as_slice());
    }

    #[test]
    fn a_missing_leader_is_skipped_without_stalling() {
        let kps = keys(4);
        // the round-2 leader (validators[2 % 4] = kps[2]) never sends its vertex
        let leader2 = kps[2].address();
        let mut dag = dag_for(&kps);
        let rebuilt = {
            let mut out = Vec::new();
            let mut prev: Vec<Hash> = Vec::new();
            for r in 0..6u64 {
                let mut now = Vec::new();
                for (i, kp) in kps.iter().enumerate() {
                    if r == 2 && kp.address() == leader2 {
                        continue;
                    }
                    let v = Vertex::sign(kp, r, prev.clone(), payload(r, i));
                    now.push(v.id());
                    out.push(v);
                }
                prev = now;
            }
            out
        };
        feed(&mut dag, &rebuilt);
        dag.order();
        let by_round: BTreeMap<u64, usize> = dag
            .ordered()
            .iter()
            .filter_map(|id| dag.get(id).map(|v| v.round))
            .fold(BTreeMap::new(), |mut m, r| {
                *m.entry(r).or_default() += 1;
                m
            });
        assert_eq!(
            by_round.get(&2).copied(),
            Some(3),
            "round 2 has three vertices, no anchor"
        );
        assert!(
            dag.ordered().len() >= 12,
            "the chain keeps ordering past the skipped leader"
        );
    }

    #[test]
    fn an_anchor_needs_f_plus_one_votes_before_it_commits() {
        let kps = keys(4);
        let vs = full_dag(&kps, 2);
        let mut dag = dag_for(&kps);
        // round 0 full; the round-0 anchor (validators[0]) gets one vote only
        feed(&mut dag, &vs[..4]);
        feed(&mut dag, &vs[4..5]);
        assert!(dag.order().is_empty(), "one vote is below f+1 = 2");
        feed(&mut dag, &vs[5..6]);
        assert_eq!(
            dag.order().len(),
            1,
            "two votes commit the anchor; its history is itself"
        );
    }

    #[test]
    fn incremental_ordering_gives_the_same_sequence_as_one_shot() {
        let kps = keys(4);
        let vs = full_dag(&kps, 9);
        // one shot, after everything has arrived
        let mut whole = dag_for(&kps);
        feed(&mut whole, &vs);
        whole.order();
        let want = whole.ordered().to_vec();
        assert!(want.len() > 20);

        // one round at a time, ordering after each round, as a node would under load
        let mut live = dag_for(&kps);
        let mut got = Vec::new();
        for chunk in vs.chunks(4) {
            feed(&mut live, chunk);
            got.extend(live.order());
        }
        assert_eq!(
            got, want,
            "stopping early never changes what has been emitted"
        );
    }
}
