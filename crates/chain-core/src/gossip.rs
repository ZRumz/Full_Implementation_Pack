//! DAG dissemination, stage 2 (Narwhal-style): getting every vertex to every node.
//!
//! This module is a pure state machine. A [`Node`] takes a message from a peer
//! and returns the messages it wants to send. It does no I/O, so the same code
//! can run over TCP later, and tests can run many nodes over a simulated,
//! lossy network.
//!
//! The protocol:
//! - The author sends its [`Vertex`] to every validator.
//! - A receiver with all parents stores the vertex in its [`Dag`] and returns
//!   an [`Message::Ack`] signed over the vertex id. A receiver missing a parent
//!   keeps the vertex in a buffer and asks for the missing ids.
//! - When the author has acks from a quorum, it forms a [`Certificate`] (proof
//!   that the vertex is available) and broadcasts it.
//! - `tick` retransmits what has not yet been acknowledged, repeats the
//!   requests for missing parents, and re-sends certificates. Duplicate vertices
//!   are answered with an ack again, so a lost ack is recovered.
//!
//! Not in this stage: ordering only counts vertices, not certified ones (the
//! commit rule still reads the DAG directly); the network transport; and any
//! bound on buffer size or retry rate.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::consensus::ValidatorSet;
use crate::crypto::{Address, Hash, Keypair};
use crate::dag::{quorum, Dag, DagError, Vertex};
use crate::finality::{chain_extend, chain_start, Cert as CheckpointCert, Finality, Vote};

/// Distance, in ordered vertices, between checkpoints. Every node uses the same value.
pub const CHECKPOINT_EVERY: u64 = 4;

/// Most vertices held while waiting for their parents. Beyond this, new orphans are
/// refused, so a peer cannot make a node buffer without bound. A refused vertex is
/// sent again by its author on the next tick, once the buffer has room.
pub const MAX_BUFFERED: usize = 4096;

/// Certificates (vertex and checkpoint) re-sent per tick. Each tick takes the
/// next window in a rotating order, so every held certificate goes out again
/// within a bounded number of ticks, and a tick costs the same however long the
/// history grows. Re-sending all of them each tick overflows a peer's queue, and
/// the overflow always hit the same tail, so those certificates never arrived.
pub const RESEND_PER_TICK: usize = 32;

/// Most missing ids asked for in one request, so a request stays well under the
/// transport's frame limit however far a node has fallen behind.
pub const MAX_REQUEST: usize = 256;

/// Rounds kept in memory and on disk behind the newest one. Rounds older than
/// this are dropped once they are ordered and a checkpoint has become FINAL. A
/// node that falls further behind than this cannot catch up from its peers'
/// vertices; it needs a snapshot from a peer, which is not built yet.
pub const KEEP_ROUNDS: u64 = 50;

/// Rounds cut in one go. A snapshot is written only when at least this many
/// rounds can be cut, so the disk is not rewritten on every checkpoint. The node
/// therefore holds between `KEEP_ROUNDS` and `KEEP_ROUNDS + CUT_EVERY` rounds.
pub const CUT_EVERY: u64 = 10;

const ACK_DOMAIN: &[u8] = b"agentnet/dag/ack/v1";

/// Bytes a validator signs to acknowledge storing a vertex.
pub fn ack_bytes(vertex: &Hash) -> Vec<u8> {
    let mut out = Vec::with_capacity(ACK_DOMAIN.len() + 32);
    out.extend_from_slice(ACK_DOMAIN);
    out.extend_from_slice(&vertex.0);
    out
}

/// Proof that a quorum of validators stored a vertex.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Certificate {
    pub vertex: Hash,
    pub signers: Vec<(Address, Vec<u8>)>,
}

impl Certificate {
    /// True when every signer is a distinct validator with a valid ack, and there
    /// are at least a quorum of them. One bad signature rejects the whole certificate.
    pub fn verify(&self, set: &ValidatorSet) -> bool {
        let mut seen = BTreeSet::new();
        let msg = ack_bytes(&self.vertex);
        for (addr, sig) in &self.signers {
            if !set.contains(addr) || !seen.insert(*addr) {
                return false;
            }
            if addr.verify(&msg, sig).is_err() {
                return false;
            }
        }
        seen.len() >= quorum(set.len())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    Vertex(Vertex),
    Ack {
        vertex: Hash,
        signer: Address,
        signature: Vec<u8>,
    },
    Cert(Certificate),
    Request(Vec<Hash>),
    CheckpointVote(Vote),
    CheckpointCert(CheckpointCert),
}

/// A message addressed to one peer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Envelope {
    pub to: Address,
    pub msg: Message,
}

/// A certificate as it is stored: a vertex certificate, or a checkpoint certificate.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CertRecord {
    Vertex(Certificate),
    Checkpoint(CheckpointCert),
}

/// A FINAL checkpoint and what a node needs to continue from it without the
/// vertices below `floor`: the ordered ids after the checkpoint, and the ids of
/// ordered vertices still held.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    /// Certificate of the checkpoint; its height is the number of ordered ids before `tail`.
    pub cert: CheckpointCert,
    /// Lowest round kept. Rounds below it are dropped.
    pub floor: u64,
    /// Ordered ids from the checkpoint height on, oldest first.
    pub tail: Vec<Hash>,
    /// Ids of ordered vertices in rounds at or above `floor`.
    pub held_ordered: Vec<Hash>,
}

#[derive(Debug)]
pub struct Node {
    kp: Keypair,
    set: ValidatorSet,
    dag: Dag,
    /// Vertices whose parents are not all stored yet.
    buffer: BTreeMap<Hash, Vertex>,
    /// Acks received for vertices this node authored.
    acks: BTreeMap<Hash, Vec<(Address, Vec<u8>)>>,
    certs: BTreeMap<Hash, Certificate>,
    fin: Finality,
    /// How many ordered ids the checkpoint chain has absorbed, and its digest.
    chained: usize,
    acc: Hash,
    /// Where the next checkpoint-certificate, vertex-certificate and own-vertex windows start.
    fin_cursor: usize,
    cert_cursor: usize,
    vertex_cursor: usize,
    /// Vertices stored since the last `take_fresh`, in insertion order. A caller
    /// that keeps them on disk drains this after every call.
    fresh: Vec<Vertex>,
    /// Vertex certificates accepted since the last `take_fresh_certs`.
    fresh_certs: Vec<CertRecord>,
    /// Checkpoint height of the last snapshot taken (0 before the first).
    snapped: u64,
}

/// The next `RESEND_PER_TICK` items of `all`, starting where the last call stopped.
fn next_window<T: Copy>(all: &[T], cursor: &mut usize) -> Vec<T> {
    if all.is_empty() {
        *cursor = 0;
        return Vec::new();
    }
    let start = *cursor % all.len();
    let n = all.len().min(RESEND_PER_TICK);
    *cursor = (start + n) % all.len();
    (0..n).map(|i| all[(start + i) % all.len()]).collect()
}

impl Node {
    pub fn new(kp: Keypair, set: ValidatorSet) -> Self {
        let dag = Dag::new(set.clone());
        let fin = Finality::new(set.clone(), kp.address());
        Node {
            kp,
            set,
            dag,
            buffer: BTreeMap::new(),
            acks: BTreeMap::new(),
            certs: BTreeMap::new(),
            fin,
            chained: 0,
            acc: chain_start(),
            fin_cursor: 0,
            cert_cursor: 0,
            vertex_cursor: 0,
            fresh: Vec::new(),
            fresh_certs: Vec::new(),
            snapped: 0,
        }
    }

    /// Returns the vertices stored since the last call, oldest first, and clears the list.
    pub fn take_fresh(&mut self) -> Vec<Vertex> {
        std::mem::take(&mut self.fresh)
    }

    /// Returns the certificates accepted since the last call, vertex and checkpoint, and clears them.
    pub fn take_fresh_certs(&mut self) -> Vec<CertRecord> {
        let mut out = std::mem::take(&mut self.fresh_certs);
        out.extend(
            self.fin
                .take_fresh()
                .into_iter()
                .map(CertRecord::Checkpoint),
        );
        out
    }

    /// Puts back vertices from [`Node::take_fresh`] that could not be stored,
    /// ahead of any stored since, so the next call returns them again in order.
    pub fn requeue_fresh(&mut self, mut vertices: Vec<Vertex>) {
        vertices.append(&mut self.fresh);
        self.fresh = vertices;
    }

    /// Puts back certificates from [`Node::take_fresh_certs`] that could not
    /// be stored, ahead of any accepted since.
    pub fn requeue_fresh_certs(&mut self, mut certs: Vec<CertRecord>) {
        certs.append(&mut self.fresh_certs);
        self.fresh_certs = certs;
    }

    /// Own checkpoint votes signed since the last call. Store them durably
    /// before sending anything; on failure hand them back with
    /// [`Node::requeue_unsaved_votes`].
    pub fn take_unsaved_votes(&mut self) -> Vec<Vote> {
        self.fin.take_unsaved()
    }

    pub fn requeue_unsaved_votes(&mut self, votes: Vec<Vote>) {
        self.fin.requeue_unsaved(votes);
    }

    /// Whether an own checkpoint vote is signed but not stored yet. While it
    /// is, no checkpoint vote or certificate may be sent.
    pub fn has_unsaved_votes(&self) -> bool {
        self.fin.has_unsaved()
    }

    /// Own checkpoint votes held, for rewriting the stored list after a cut.
    pub fn own_checkpoint_votes(&self) -> Vec<Vote> {
        self.fin.own_votes()
    }

    /// Puts back an own checkpoint vote stored before a restart. Call after
    /// the snapshot is restored and before anything is ordered.
    pub fn restore_own_vote(&mut self, vote: Vote) -> bool {
        self.fin.restore_own_vote(vote)
    }

    /// Times this node computed a checkpoint digest other than the one it
    /// signed at that height, and refused to sign it.
    pub fn checkpoint_conflicts(&self) -> u64 {
        self.fin.conflicts()
    }

    /// Whether this node stopped ordering because a quorum certificate
    /// disagreed with its own checkpoint digest (fail-stop).
    pub fn halted(&self) -> bool {
        self.fin.mismatch().is_some()
    }

    /// The certificate that disagreed with this node's digest, if any.
    pub fn digest_mismatch(&self) -> Option<&crate::finality::Mismatch> {
        self.fin.mismatch()
    }

    /// Metric `finality_digest_mismatch`: certificates that disagreed with
    /// this node's own digest.
    pub fn finality_digest_mismatch(&self) -> u64 {
        self.fin.mismatches()
    }

    /// Every vertex held, parents before children, for rewriting the vertex log.
    pub fn held_vertices(&self) -> Vec<Vertex> {
        self.dag.in_round_order().cloned().collect()
    }

    /// Every certificate held, for rewriting the certificate log.
    pub fn held_certs(&self) -> Vec<CertRecord> {
        let mut out: Vec<CertRecord> = self
            .certs
            .values()
            .cloned()
            .map(CertRecord::Vertex)
            .collect();
        out.extend(self.fin.certs().cloned().map(CertRecord::Checkpoint));
        out
    }

    /// Puts a vertex that this node stored before a restart back into the DAG.
    /// Nothing is sent, acked or queued for storage again. Returns `Ok(false)`
    /// for a vertex below the pruned floor, which is not kept.
    pub fn restore(&mut self, v: Vertex) -> Result<bool, DagError> {
        if v.round < self.dag.floor() {
            return Ok(false);
        }
        self.dag.insert(v).map(|_| true)
    }

    /// Puts back a certificate stored before a restart. A vertex certificate is
    /// only kept when its vertex is held, since a certificate for an unknown
    /// vertex would be requested on every tick. Returns true if it was kept.
    pub fn restore_cert(&mut self, rec: CertRecord) -> bool {
        match rec {
            CertRecord::Vertex(c) => {
                if !self.dag.contains(&c.vertex) || !c.verify(&self.set) {
                    return false;
                }
                self.dag.certify(c.vertex);
                self.certs.insert(c.vertex, c);
                true
            }
            CertRecord::Checkpoint(c) => self.fin.restore_cert(c),
        }
    }

    /// Highest height whose ordered prefix has a quorum certificate: FINAL.
    pub fn final_height(&self) -> u64 {
        self.fin.final_height()
    }

    /// The digest of the FINAL checkpoint, or `None` before the first one.
    pub fn final_digest(&self) -> Option<Hash> {
        // certificates come in height order, so the last one is the highest
        self.fin.certs().last().map(|c| c.digest)
    }

    /// Total ordered ids so far, including those no longer held.
    pub fn ordered_len(&self) -> usize {
        self.dag.ordered_len()
    }

    /// Lowest round this node would keep if it took a snapshot now: rounds older
    /// than [`KEEP_ROUNDS`] behind the newest one, and only while every vertex
    /// of the round is ordered. Never goes down.
    pub fn snapshot_floor(&self) -> u64 {
        let floor = self.dag.floor();
        let Some(top) = self.dag.top_round() else {
            return floor;
        };
        let target = top.saturating_sub(KEEP_ROUNDS);
        let mut f = floor;
        while f < target && self.dag.round_ordered(f) {
            f += 1;
        }
        f
    }

    /// Builds the snapshot for the newest FINAL checkpoint, when that checkpoint is
    /// newer than the last snapshot and at least [`CUT_EVERY`] rounds can be cut.
    /// Does not change the node: call [`Node::apply_snapshot`] after the snapshot is stored.
    pub fn plan_snapshot(&self) -> Option<Snapshot> {
        let h = self.fin.final_height();
        if h <= self.snapped {
            return None;
        }
        let floor = self.snapshot_floor();
        if floor < self.dag.floor() + CUT_EVERY {
            return None;
        }
        let cert = self.fin.cert(h)?.clone();
        let h_us = h as usize;
        if h_us < self.dag.base() || h_us > self.dag.ordered_len() {
            return None;
        }
        let tail = self.dag.ordered_from(h_us).to_vec();
        let held_ordered: Vec<Hash> = self
            .dag
            .ordered_held()
            .filter(|id| self.dag.get(id).is_some_and(|v| v.round >= floor))
            .copied()
            .collect();
        Some(Snapshot {
            cert,
            floor,
            tail,
            held_ordered,
        })
    }

    /// Cuts what a stored snapshot makes unnecessary: the ordered ids before its
    /// checkpoint, the rounds below its floor with their certificates and acks,
    /// and the checkpoint state below its height.
    pub fn apply_snapshot(&mut self, s: &Snapshot) {
        let h = s.cert.height as usize;
        self.dag.trim_ordered(h);
        let removed = self.dag.prune_below(s.floor);
        for id in &removed {
            self.certs.remove(id);
            self.acks.remove(id);
            self.buffer.remove(id);
        }
        self.buffer.retain(|_, v| v.round >= s.floor);
        self.fin.prune_below(s.cert.height);
        self.snapped = s.cert.height;
    }

    /// Continues from a stored snapshot. The checkpoint chain resumes at its height,
    /// the ordered tail is held, and the rounds below the floor are not kept. Call
    /// before any vertex or certificate is restored. Fails if the certificate does not verify.
    pub fn restore_snapshot(&mut self, s: Snapshot) -> Result<(), String> {
        if !s.cert.verify(&self.set) {
            return Err(format!(
                "the snapshot certificate at height {} does not verify",
                s.cert.height
            ));
        }
        let h = s.cert.height;
        let acc = s.cert.digest;
        self.fin.prune_below(h);
        self.fin.restore_cert(s.cert);
        self.dag
            .restore_order(h as usize, s.floor, s.tail, s.held_ordered);
        self.chained = h as usize;
        self.acc = acc;
        self.snapped = h;
        Ok(())
    }

    /// Orders what can be ordered and signs a checkpoint each time the ordered
    /// prefix reaches a multiple of [`CHECKPOINT_EVERY`]. Runs from `tick`, so a
    /// node that orders later than its peers still votes; nothing has to call it.
    fn checkpoint_step(&mut self) -> Vec<Envelope> {
        let mut out = Vec::new();
        if self.halted() {
            return out;
        }
        self.order();
        while self.chained < self.dag.ordered_len() {
            let id = self.dag.ordered_at(self.chained);
            self.acc = chain_extend(&self.acc, &id);
            self.chained += 1;
            let h = self.chained as u64;
            if h.is_multiple_of(CHECKPOINT_EVERY) {
                if self.fin.note_local(h, self.acc).is_err() {
                    // a quorum certified another prefix: stop here
                    return out;
                }
                if let Some(vote) = self.fin.sign(&self.kp, h, self.acc) {
                    out.extend(self.broadcast(Message::CheckpointVote(vote.clone())));
                    if let Some(cert) = self.fin.add_vote(vote) {
                        out.extend(self.broadcast(Message::CheckpointCert(cert)));
                    }
                }
            }
        }
        out
    }

    pub fn address(&self) -> Address {
        self.kp.address()
    }

    pub fn dag(&self) -> &Dag {
        &self.dag
    }

    pub fn buffered(&self) -> usize {
        self.buffer.len()
    }

    pub fn certificate(&self, vertex: &Hash) -> Option<&Certificate> {
        self.certs.get(vertex)
    }

    /// Orders the DAG. Every vertex with a certificate counts as certified.
    /// Orders nothing once the node is halted (see [`Node::halted`]).
    pub fn order(&mut self) -> Vec<Hash> {
        if self.halted() {
            return Vec::new();
        }
        for id in self.certs.keys() {
            self.dag.certify(*id);
        }
        self.dag.order()
    }

    fn peers(&self) -> Vec<Address> {
        let me = self.address();
        self.set
            .members()
            .iter()
            .copied()
            .filter(|a| *a != me)
            .collect()
    }

    fn broadcast(&self, msg: Message) -> Vec<Envelope> {
        self.peers()
            .into_iter()
            .map(|to| Envelope {
                to,
                msg: msg.clone(),
            })
            .collect()
    }

    /// Creates and stores this node's vertex for `round`, then sends it to all peers.
    /// The parents must already be in this node's DAG.
    pub fn propose(
        &mut self,
        round: u64,
        parents: Vec<Hash>,
        payload: Hash,
    ) -> Result<Vec<Envelope>, DagError> {
        let v = Vertex::sign(&self.kp, round, parents, payload);
        let id = v.id();
        self.dag.insert(v.clone())?;
        self.fresh.push(v.clone());
        self.record_ack(id, self.address(), self.kp.sign(&ack_bytes(&id)))?;
        let mut out = self.broadcast(Message::Vertex(v));
        out.extend(self.maybe_certify(id));
        Ok(out)
    }

    /// Handles a message from `from`, returning the messages to send in reply.
    pub fn handle(&mut self, from: Address, msg: Message) -> Vec<Envelope> {
        match msg {
            Message::Vertex(v) => self.on_vertex(from, v),
            Message::Ack {
                vertex,
                signer,
                signature,
            } => {
                // an ack for a vertex we did not author is ignored
                let _ = self.record_ack(vertex, signer, signature);
                self.maybe_certify(vertex)
            }
            Message::Cert(c) => self.on_cert(from, c),
            Message::Request(ids) => ids
                .iter()
                .filter_map(|id| self.dag.get(id).cloned())
                .map(|v| Envelope {
                    to: from,
                    msg: Message::Vertex(v),
                })
                .collect(),
            Message::CheckpointVote(vote) => match self.fin.add_vote(vote) {
                Some(cert) => self.broadcast(Message::CheckpointCert(cert)),
                None => Vec::new(),
            },
            Message::CheckpointCert(cert) => {
                self.fin.add_cert(cert);
                Vec::new()
            }
        }
    }

    /// Retransmits what is still missing. Call this regularly.
    pub fn tick(&mut self) -> Vec<Envelope> {
        let mut out = self.checkpoint_step();
        let mut missing: BTreeSet<Hash> = BTreeSet::new();
        for v in self.buffer.values() {
            missing.extend(v.parents.iter().filter(|p| !self.dag.contains(p)));
        }
        // a certificate for a vertex we lack: its request may have been lost
        missing.extend(self.certs.keys().filter(|id| !self.dag.contains(id)));
        if !missing.is_empty() {
            let ids: Vec<Hash> = missing.into_iter().take(MAX_REQUEST).collect();
            out.extend(self.peers().into_iter().map(|to| Envelope {
                to,
                msg: Message::Request(ids.clone()),
            }));
        }
        // checkpoints: re-send our votes until certified, and the certificates we
        // hold. A halted node sends no vote: its own prefix is in doubt.
        if !self.halted() {
            for vote in self.fin.pending_own_votes() {
                out.extend(self.broadcast(Message::CheckpointVote(vote)));
            }
        }
        // Certificates go out again in rotating windows. Only the author can certify
        // its own vertex, so if the author crashed after some nodes got the
        // certificate, the others can only learn it from a peer.
        let heights: Vec<u64> = self.fin.certs().map(|c| c.height).collect();
        for h in next_window(&heights, &mut self.fin_cursor) {
            if let Some(c) = self.fin.cert(h).cloned() {
                out.extend(self.broadcast(Message::CheckpointCert(c)));
            }
        }
        let ids: Vec<Hash> = self.certs.keys().copied().collect();
        for id in next_window(&ids, &mut self.cert_cursor) {
            if let Some(c) = self.certs.get(&id).cloned() {
                out.extend(self.broadcast(Message::Cert(c)));
            }
        }
        // our own uncertified vertices are re-sent in rotating windows, so that acks
        // can come back; a tick costs the same however many are waiting
        let me = self.address();
        let uncertified: Vec<Hash> = self
            .dag
            .vertices_of(me)
            .map(|v| v.id())
            .filter(|id| !self.certs.contains_key(id))
            .collect();
        for id in next_window(&uncertified, &mut self.vertex_cursor) {
            if let Some(v) = self.dag.get(&id).cloned() {
                out.extend(self.broadcast(Message::Vertex(v)));
            }
        }
        out
    }

    fn on_vertex(&mut self, from: Address, v: Vertex) -> Vec<Envelope> {
        let id = v.id();
        if v.round < self.dag.floor() {
            // pruned: the round is ordered and no longer kept
            return Vec::new();
        }
        if self.dag.contains(&id) {
            // duplicate: answer again, the sender may have lost our ack
            return self.ack_to(&v, id);
        }
        if self.buffer.contains_key(&id) {
            return Vec::new();
        }
        if !self.set.contains(&v.author) || v.verify_signature().is_err() {
            return Vec::new();
        }
        // parents of the lowest held round were pruned, so they are not waited for
        let missing: Vec<Hash> = if v.round == self.dag.floor() {
            Vec::new()
        } else {
            v.parents
                .iter()
                .copied()
                .filter(|p| !self.dag.contains(p))
                .collect()
        };
        if !missing.is_empty() {
            if self.buffer.len() >= MAX_BUFFERED {
                return Vec::new();
            }
            self.buffer.insert(id, v);
            return vec![Envelope {
                to: from,
                msg: Message::Request(missing),
            }];
        }
        let mut out = Vec::new();
        self.store(v, &mut out);
        // storing may have released buffered children; keep going until nothing changes
        loop {
            let ready: Vec<Hash> = self
                .buffer
                .iter()
                .filter(|(_, b)| b.parents.iter().all(|p| self.dag.contains(p)))
                .map(|(id, _)| *id)
                .collect();
            if ready.is_empty() {
                break;
            }
            for id in ready {
                if let Some(b) = self.buffer.remove(&id) {
                    self.store(b, &mut out);
                }
            }
        }
        out
    }

    /// Stores a vertex whose parents are all present, and acks it. Refused
    /// vertices (for example equivocation) are dropped.
    fn store(&mut self, v: Vertex, out: &mut Vec<Envelope>) {
        let id = v.id();
        if self.dag.insert(v.clone()).is_ok() {
            self.fresh.push(v.clone());
            out.extend(self.ack_to(&v, id));
        }
    }

    fn ack_to(&self, v: &Vertex, id: Hash) -> Vec<Envelope> {
        let sig = self.kp.sign(&ack_bytes(&id));
        vec![Envelope {
            to: v.author,
            msg: Message::Ack {
                vertex: id,
                signer: self.address(),
                signature: sig,
            },
        }]
    }

    fn record_ack(
        &mut self,
        vertex: Hash,
        signer: Address,
        signature: Vec<u8>,
    ) -> Result<(), DagError> {
        match self.dag.get(&vertex) {
            Some(v) if v.author == self.address() => {}
            _ => return Err(DagError::UnknownAuthor),
        }
        if !self.set.contains(&signer) || signer.verify(&ack_bytes(&vertex), &signature).is_err() {
            return Err(DagError::BadSignature);
        }
        let list = self.acks.entry(vertex).or_default();
        if !list.iter().any(|(a, _)| *a == signer) {
            list.push((signer, signature));
        }
        Ok(())
    }

    /// If this node authored `id` and has a quorum of acks, certify it and broadcast the certificate.
    fn maybe_certify(&mut self, id: Hash) -> Vec<Envelope> {
        if self.certs.contains_key(&id) {
            return Vec::new();
        }
        let have = self.acks.get(&id).map(|a| a.len()).unwrap_or(0);
        if have < quorum(self.set.len()) {
            return Vec::new();
        }
        let mut signers = self.acks.get(&id).cloned().unwrap_or_default();
        signers.sort_by_key(|(a, _)| *a);
        let cert = Certificate {
            vertex: id,
            signers,
        };
        self.certs.insert(id, cert.clone());
        self.fresh_certs.push(CertRecord::Vertex(cert.clone()));
        self.broadcast(Message::Cert(cert))
    }

    fn on_cert(&mut self, from: Address, c: Certificate) -> Vec<Envelope> {
        if self.certs.contains_key(&c.vertex) || !c.verify(&self.set) {
            return Vec::new();
        }
        let known = self.dag.contains(&c.vertex);
        self.certs.insert(c.vertex, c.clone());
        self.fresh_certs.push(CertRecord::Vertex(c.clone()));
        if known {
            Vec::new()
        } else {
            vec![Envelope {
                to: from,
                msg: Message::Request(vec![c.vertex]),
            }]
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::Dag;

    fn keys(n: usize) -> Vec<Keypair> {
        (0..n)
            .map(|i| Keypair::insecure_from_label(&format!("v{i}")))
            .collect()
    }

    fn set_of(kps: &[Keypair]) -> ValidatorSet {
        ValidatorSet::new(kps.iter().map(|k| k.address()).collect()).unwrap()
    }

    fn payload(round: u64, i: usize) -> Hash {
        Hash::digest(format!("tx-{round}-{i}").as_bytes())
    }

    #[test]
    fn a_child_waits_for_its_parent_and_asks_for_it() {
        let kps = keys(4);
        let set = set_of(&kps);
        let r0: Vec<Vertex> = kps
            .iter()
            .enumerate()
            .map(|(i, k)| Vertex::sign(k, 0, vec![], payload(0, i)))
            .collect();
        let ids: Vec<Hash> = r0.iter().map(|v| v.id()).collect();
        let child = Vertex::sign(&kps[1], 1, ids[..3].to_vec(), payload(1, 1));

        let mut node = Node::new(Keypair::insecure_from_label("v0"), set);
        let out = node.handle(kps[1].address(), Message::Vertex(child.clone()));
        assert_eq!(node.buffered(), 1);
        assert_eq!(node.dag().len(), 0);
        assert!(matches!(&out[..], [Envelope { msg: Message::Request(r), .. }] if r.len() == 3));

        // the parents arrive; the child is released and acked
        let mut acks = 0;
        for v in r0 {
            let out = node.handle(v.author, Message::Vertex(v));
            acks += out
                .iter()
                .filter(|e| matches!(e.msg, Message::Ack { .. }))
                .count();
        }
        assert_eq!(node.buffered(), 0);
        assert!(node.dag().contains(&child.id()));
        assert_eq!(acks, 4 + 1, "four parents and the child each get one ack");
    }

    #[test]
    fn a_duplicate_vertex_is_acked_again_so_a_lost_ack_is_recovered() {
        let kps = keys(4);
        let set = set_of(&kps);
        let v = Vertex::sign(&kps[1], 0, vec![], payload(0, 1));
        let mut node = Node::new(Keypair::insecure_from_label("v0"), set);
        let first = node.handle(kps[1].address(), Message::Vertex(v.clone()));
        let again = node.handle(kps[1].address(), Message::Vertex(v.clone()));
        assert_eq!(first.len(), 1);
        assert_eq!(again.len(), 1, "duplicate triggers a fresh ack");
    }

    #[test]
    fn forged_certificates_are_rejected() {
        let kps = keys(4);
        let set = set_of(&kps);
        let id = Hash::digest(b"some vertex");
        let sign = |k: &Keypair| (k.address(), k.sign(&ack_bytes(&id)));

        let good = Certificate {
            vertex: id,
            signers: vec![sign(&kps[0]), sign(&kps[1]), sign(&kps[2])],
        };
        assert!(good.verify(&set));

        let short = Certificate {
            vertex: id,
            signers: vec![sign(&kps[0]), sign(&kps[1])],
        };
        assert!(
            !short.verify(&set),
            "two of four is below the quorum of three"
        );

        let dup = Certificate {
            vertex: id,
            signers: vec![sign(&kps[0]), sign(&kps[0]), sign(&kps[1])],
        };
        assert!(!dup.verify(&set), "one validator counted twice");

        let outsider = Keypair::insecure_from_label("eve");
        let bad = Certificate {
            vertex: id,
            signers: vec![
                sign(&kps[0]),
                sign(&kps[1]),
                (outsider.address(), outsider.sign(&ack_bytes(&id))),
            ],
        };
        assert!(
            !bad.verify(&set),
            "a non-validator signature voids the certificate"
        );

        let wrong_vertex = Certificate {
            vertex: Hash::digest(b"other"),
            signers: vec![sign(&kps[0]), sign(&kps[1]), sign(&kps[2])],
        };
        assert!(
            !wrong_vertex.verify(&set),
            "acks for one vertex do not certify another"
        );
    }

    /// Simple deterministic generator, so the lossy schedule is the same on every run.
    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 33
        }
    }

    type Queue = Vec<(Address, Address, Message)>;

    /// What goes wrong in a run, after the DAG has been built.
    #[derive(Clone, Copy)]
    enum Fault {
        None,
        /// The last `k` nodes are cut off for `ticks` ticks, then the link heals.
        Partition {
            k: usize,
            ticks: u64,
        },
        /// The last `k` nodes crash and never come back.
        Crash {
            k: usize,
        },
    }

    struct Run {
        nodes: Vec<Node>,
        ids: Vec<Hash>,
        kps: Vec<Keypair>,
        /// Indexes of nodes that are still up at the end.
        live: Vec<usize>,
        /// Each node's FINAL height just before the fault, and just after the fault window.
        before_fault: Vec<u64>,
        during_fault: Vec<u64>,
    }

    fn index_of(nodes: &[Node], addr: Address) -> usize {
        nodes.iter().position(|nd| nd.address() == addr).unwrap()
    }

    /// Delivers queued messages in a random order, dropping some. Messages to or
    /// from a cut node are always dropped.
    fn pump(
        nodes: &mut [Node],
        queue: &mut Queue,
        rng: &mut Lcg,
        drop_per_mille: u64,
        cut: &BTreeSet<Address>,
    ) {
        while !queue.is_empty() {
            let i = (rng.next() as usize) % queue.len();
            let (from, to, msg) = queue.swap_remove(i);
            if cut.contains(&from) || cut.contains(&to) || rng.next() % 1000 < drop_per_mille {
                continue;
            }
            let idx = index_of(nodes, to);
            let replies = nodes[idx].handle(from, msg);
            let me = nodes[idx].address();
            queue.extend(replies.into_iter().map(|e| (me, e.to, e.msg)));
        }
    }

    fn tick_all(nodes: &mut [Node], queue: &mut Queue) {
        for nd in nodes.iter_mut() {
            let me = nd.address();
            queue.extend(nd.tick().into_iter().map(|e| (me, e.to, e.msg)));
        }
    }

    /// Builds `rounds` rounds of vertices over a lossy, reordering network, then
    /// applies `fault` and keeps ticking. Nodes only sign checkpoints from `tick`.
    fn run(n: usize, rounds: u64, drop: u64, seed: u64, fault: Fault) -> Run {
        let kps = keys(n);
        let set = set_of(&kps);
        let mut nodes: Vec<Node> = (0..n)
            .map(|i| Node::new(Keypair::insecure_from_label(&format!("v{i}")), set.clone()))
            .collect();
        let mut rng = Lcg(seed);
        let mut queue: Queue = Vec::new();
        let mut all_ids: Vec<Hash> = Vec::new();
        let mut prev: Vec<Hash> = Vec::new();
        let none = BTreeSet::new();

        for r in 0..rounds {
            let mut now = Vec::new();
            for (i, kp) in kps.iter().enumerate() {
                // a validator proposes once it holds the whole previous round
                let idx = index_of(&nodes, kp.address());
                let mut waited = 0;
                while !prev.iter().all(|p| nodes[idx].dag().contains(p)) {
                    waited += 1;
                    assert!(
                        waited < 500,
                        "node {i} never got round {} parents",
                        r.saturating_sub(1)
                    );
                    tick_all(&mut nodes, &mut queue);
                    pump(&mut nodes, &mut queue, &mut rng, drop, &none);
                }
                let out = nodes[idx].propose(r, prev.clone(), payload(r, i)).unwrap();
                let me = nodes[idx].address();
                queue.extend(out.into_iter().map(|e| (me, e.to, e.msg)));
                let id = nodes[idx]
                    .dag()
                    .vertices_of(me)
                    .find(|v| v.round == r)
                    .unwrap()
                    .id();
                now.push(id);
                all_ids.push(id);
                pump(&mut nodes, &mut queue, &mut rng, drop, &none);
            }
            prev = now;
        }

        let cut: BTreeSet<Address> = match fault {
            Fault::None => BTreeSet::new(),
            Fault::Partition { k, .. } | Fault::Crash { k } => {
                nodes[n - k..].iter().map(|nd| nd.address()).collect()
            }
        };
        let live: Vec<usize> = match fault {
            Fault::Crash { k } => (0..n - k).collect(),
            _ => (0..n).collect(),
        };
        let fault_ticks = match fault {
            Fault::Partition { ticks, .. } => ticks,
            _ => 200,
        };
        assert!(fault_ticks > 0);

        // the fault starts as soon as the DAG is built, before any checkpoint can form
        let before_fault: Vec<u64> = nodes.iter().map(|nd| nd.final_height()).collect();
        for _ in 0..fault_ticks {
            tick_all(&mut nodes, &mut queue);
            pump(&mut nodes, &mut queue, &mut rng, drop, &cut);
        }
        let during_fault: Vec<u64> = nodes.iter().map(|nd| nd.final_height()).collect();

        // heal and let retries finish; a crash never heals
        let after: &BTreeSet<Address> = match fault {
            Fault::Crash { .. } => &cut,
            _ => &none,
        };
        for _ in 0..300 {
            tick_all(&mut nodes, &mut queue);
            pump(&mut nodes, &mut queue, &mut rng, drop, after);
        }
        Run {
            nodes,
            ids: all_ids,
            kps,
            live,
            before_fault,
            during_fault,
        }
    }

    /// The height the live nodes must reach: the largest checkpoint their common prefix covers.
    fn expected_final(run: &Run) -> u64 {
        let len = run.nodes[run.live[0]].dag().ordered().len() as u64;
        for &i in &run.live {
            assert_eq!(
                run.nodes[i].dag().ordered().len() as u64,
                len,
                "live nodes ordered different lengths"
            );
        }
        (len / CHECKPOINT_EVERY) * CHECKPOINT_EVERY
    }

    /// Re-sending is bounded per tick, and a few ticks reach every item, however many are held.
    #[test]
    fn resend_windows_are_bounded_and_cover_everything() {
        let items: Vec<u64> = (0..1_000).collect();
        let mut cursor = 0;
        let mut seen = BTreeSet::new();
        let ticks = items.len().div_ceil(RESEND_PER_TICK);
        for _ in 0..ticks {
            let w = next_window(&items, &mut cursor);
            assert!(w.len() <= RESEND_PER_TICK);
            seen.extend(w);
        }
        assert_eq!(seen.len(), items.len());
        assert!(next_window::<u64>(&[], &mut cursor).is_empty());
    }

    #[test]
    fn checkpoints_reach_final_without_any_manual_trigger() {
        let run = run(4, 5, 0, 7, Fault::None);
        for nd in &run.nodes {
            assert_eq!(nd.dag().len(), run.ids.len());
            assert_eq!(nd.buffered(), 0);
            for id in &run.ids {
                assert!(
                    nd.certificate(id).is_some(),
                    "every node holds a certificate for every vertex"
                );
            }
        }
        let want = expected_final(&run);
        assert!(want > 0, "enough is ordered to reach a checkpoint");
        for nd in &run.nodes {
            assert_eq!(
                nd.final_height(),
                want,
                "prefix up to the checkpoint is FINAL"
            );
        }
    }

    #[test]
    fn lossy_reordered_network_converges_to_the_reference_order() {
        let run = run(4, 6, 300, 42, Fault::None);
        let set = set_of(&run.kps);
        let mut reference = Dag::new(set);
        for nd in &run.nodes {
            assert_eq!(
                nd.dag().len(),
                run.ids.len(),
                "every node has every vertex despite 30% loss"
            );
        }
        let source = &run.nodes[0];
        for id in &run.ids {
            reference
                .insert(source.dag().get(id).unwrap().clone())
                .unwrap();
            reference.certify(*id);
        }
        reference.order();
        let want = reference.ordered().to_vec();
        assert!(!want.is_empty());
        for nd in &run.nodes {
            assert_eq!(
                nd.dag().ordered(),
                want.as_slice(),
                "node {:?} orders differently",
                nd.address()
            );
        }
        let final_at = expected_final(&run);
        assert!(final_at > 0);
        for nd in &run.nodes {
            assert_eq!(
                nd.final_height(),
                final_at,
                "every node reaches the same FINAL height under loss"
            );
        }
    }

    #[test]
    fn convergence_holds_for_several_loss_schedules() {
        for seed in [1u64, 2, 3] {
            let run = run(4, 4, 400, seed, Fault::None);
            let want = expected_final(&run);
            for nd in &run.nodes {
                assert_eq!(
                    nd.dag().len(),
                    run.ids.len(),
                    "seed {seed}: a node is missing vertices"
                );
                assert_eq!(nd.buffered(), 0, "seed {seed}: a node is still buffering");
                assert_eq!(nd.final_height(), want, "seed {seed}: FINAL differs");
            }
        }
    }

    #[test]
    fn a_crashed_node_does_not_stop_the_live_quorum_from_finalizing() {
        // n=4, f=1: the three live nodes are a quorum on their own.
        let run = run(4, 5, 200, 11, Fault::Crash { k: 1 });
        let want = expected_final(&run);
        assert!(want > 0);
        for &i in &run.live {
            assert_eq!(
                run.nodes[i].final_height(),
                want,
                "live node {i} must finalize"
            );
        }
        assert_eq!(
            run.nodes[3].final_height(),
            run.before_fault[3],
            "the crashed node gains nothing"
        );
    }

    #[test]
    fn a_partition_below_quorum_stalls_and_resumes_after_it_heals() {
        // n=4, f=1, quorum 3: cutting off two nodes leaves neither side a quorum.
        let run = run(4, 5, 0, 5, Fault::Partition { k: 2, ticks: 150 });
        assert!(
            run.before_fault.iter().all(|&h| h == 0),
            "the cut starts before anything is final"
        );
        assert_eq!(
            run.during_fault, run.before_fault,
            "no node finalizes while the cut lasts"
        );
        let want = expected_final(&run);
        assert!(want > 0);
        for nd in &run.nodes {
            assert_eq!(
                nd.final_height(),
                want,
                "after healing every node reaches FINAL"
            );
        }
    }

    #[test]
    fn the_orphan_buffer_is_bounded() {
        let kps = keys(4);
        let set = set_of(&kps);
        let mut node = Node::new(Keypair::insecure_from_label("v0"), set);
        // orphans whose parent is unknown: each would sit in the buffer
        for i in 0..(MAX_BUFFERED + 5) {
            let parent = Hash::digest(&(i as u64).to_be_bytes());
            let v = Vertex::sign(&kps[1], 1, vec![parent], payload(1, i));
            node.handle(kps[1].address(), Message::Vertex(v));
        }
        assert_eq!(
            node.buffered(),
            MAX_BUFFERED,
            "orphans beyond the bound are refused"
        );
    }

    /// Own vertices without a certificate are re-sent a window at a time, so one tick
    /// costs at most `RESEND_PER_TICK` per peer, and a few ticks reach all of them.
    #[test]
    fn own_uncertified_vertices_are_resent_in_bounded_windows() {
        let kps = keys(4);
        let set = set_of(&kps);
        let me = kps[0].address();
        let mut node = Node::new(Keypair::insecure_from_label("v0"), set);
        let rounds = 100u64;
        let mut prev: Vec<Hash> = Vec::new();
        let mut mine: Vec<Hash> = Vec::new();
        for r in 0..rounds {
            let mut now = Vec::new();
            for (i, kp) in kps.iter().enumerate() {
                if i == 0 {
                    // no acks ever come back, so none of these is certified
                    node.propose(r, prev.clone(), payload(r, i)).unwrap();
                    let id = node
                        .dag()
                        .vertices_of(me)
                        .find(|v| v.round == r)
                        .unwrap()
                        .id();
                    mine.push(id);
                    now.push(id);
                } else {
                    let v = Vertex::sign(kp, r, prev.clone(), payload(r, i));
                    now.push(v.id());
                    node.handle(kp.address(), Message::Vertex(v));
                }
            }
            prev = now;
        }
        let ticks = mine.len().div_ceil(RESEND_PER_TICK);
        let mut seen = BTreeSet::new();
        for _ in 0..ticks {
            let out = node.tick();
            let sent: Vec<Hash> = out
                .iter()
                .filter_map(|e| match &e.msg {
                    Message::Vertex(v) if v.author == me => Some(v.id()),
                    _ => None,
                })
                .collect();
            assert!(
                sent.len() <= RESEND_PER_TICK * 3,
                "one tick sent {} own vertices",
                sent.len()
            );
            seen.extend(sent);
        }
        assert_eq!(
            seen.len(),
            mine.len(),
            "a few ticks reach every uncertified vertex"
        );
    }

    /// Certificates and checkpoints are kept on disk and come back on restart,
    /// without being queued for storage again.
    #[test]
    fn certificates_and_checkpoints_come_back_after_a_restart() {
        let run = run(4, 5, 0, 7, Fault::None);
        let original = &run.nodes[0];
        assert!(original.final_height() > 0);
        let mut back = Node::new(Keypair::insecure_from_label("v0"), set_of(&run.kps));
        for v in original.held_vertices() {
            assert!(back.restore(v).unwrap());
        }
        for rec in original.held_certs() {
            assert!(back.restore_cert(rec));
        }
        assert_eq!(back.final_height(), original.final_height());
        assert_eq!(back.final_digest(), original.final_digest());
        for id in &run.ids {
            assert!(
                back.certificate(id).is_some(),
                "a vertex certificate came back"
            );
        }
        // no snapshot here, so the whole ordered sequence is rebuilt from the restored DAG
        let rebuilt = back.order();
        assert_eq!(back.dag().ordered(), original.dag().ordered());
        assert_eq!(rebuilt.len(), original.dag().ordered().len());
        assert!(
            back.take_fresh_certs().is_empty(),
            "restored certificates are not stored twice"
        );
        assert!(back.take_fresh().is_empty());
    }

    /// Cutting old rounds keeps the order, and a node restored from the snapshot
    /// holds the same checkpoint and the same ordered length as the one that kept running.
    #[test]
    fn cutting_old_rounds_keeps_the_order_and_a_restore_resumes_from_the_snapshot() {
        let rounds = KEEP_ROUNDS + 30;
        let run = run(4, rounds, 0, 21, Fault::None);
        let want_len = run.nodes[0].ordered_len();
        let want_final = run.nodes[0].final_height();
        assert!(want_final > 0);
        let held_before = run.ids.len();
        let mut nodes = run.nodes;
        let mut snap0 = None;
        for (i, nd) in nodes.iter_mut().enumerate() {
            let snap = nd
                .plan_snapshot()
                .expect("a FINAL checkpoint is ready to snapshot");
            nd.apply_snapshot(&snap);
            if i == 0 {
                snap0 = Some(snap);
            }
            assert!(nd.dag().floor() > 0, "old rounds are cut");
            assert!(
                nd.dag().len() < held_before,
                "fewer vertices are held after the cut"
            );
            assert_eq!(
                nd.ordered_len(),
                want_len,
                "cutting does not change the ordered length"
            );
            assert_eq!(nd.final_height(), want_final);
            assert!(
                nd.plan_snapshot().is_none(),
                "the same checkpoint is not snapshotted twice"
            );
        }
        let snap = snap0.unwrap();

        // a snapshot whose certificate does not verify is refused
        let mut forged = snap.clone();
        forged.cert.digest = Hash::digest(b"forged");
        assert!(
            Node::new(Keypair::insecure_from_label("v0"), set_of(&run.kps))
                .restore_snapshot(forged)
                .is_err()
        );

        let mut back = Node::new(Keypair::insecure_from_label("v0"), set_of(&run.kps));
        back.restore_snapshot(snap).unwrap();
        for v in nodes[0].held_vertices() {
            back.restore(v).unwrap();
        }
        for rec in nodes[0].held_certs() {
            back.restore_cert(rec);
        }
        assert!(
            back.order().is_empty(),
            "nothing is ordered twice after the restore"
        );
        assert_eq!(back.ordered_len(), want_len);
        assert_eq!(back.final_height(), want_final);
        assert_eq!(back.final_digest(), nodes[0].final_digest());
        assert_eq!(
            back.dag().ordered_from(back.dag().base()),
            nodes[0].dag().ordered_from(nodes[0].dag().base())
        );
    }

    /// R6: with no quorum alive no checkpoint certifies, so a node holds
    /// digests of its own. A certificate with a full quorum of valid
    /// signatures on another digest is not FINAL for it, is counted, and the
    /// node stops ordering and signing (fail-stop).
    #[test]
    fn a_quorum_certificate_on_another_digest_halts_the_node() {
        let mut run = run(4, 8, 0, 7, Fault::Crash { k: 2 });
        let i = run.live[0];
        let ordered = run.nodes[i].dag().ordered().len() as u64;
        assert!(
            ordered >= CHECKPOINT_EVERY,
            "nothing ordered to compare with"
        );
        assert_eq!(
            run.nodes[i].final_height(),
            0,
            "no quorum, so nothing certified"
        );
        let h = CHECKPOINT_EVERY;
        let wrong = Hash::digest(b"a prefix this node never ordered");
        let cert = CheckpointCert {
            height: h,
            digest: wrong,
            signers: run.kps[..3]
                .iter()
                .map(|k| {
                    (
                        k.address(),
                        k.sign(&crate::finality::checkpoint_bytes(h, &wrong)),
                    )
                })
                .collect(),
        };
        assert!(cert.verify(&set_of(&run.kps)), "a valid quorum certificate");
        let from = run.kps[1].address();
        run.nodes[i].handle(from, Message::CheckpointCert(cert));
        let node = &mut run.nodes[i];
        assert_eq!(node.final_height(), 0, "not FINAL");
        assert_eq!(node.finality_digest_mismatch(), 1);
        assert!(node.halted());
        assert_eq!(node.digest_mismatch().unwrap().certified, wrong);
        // fail-stop: nothing more is ordered or signed
        let before = node.dag().ordered().len();
        assert!(node.order().is_empty());
        let sent = node.tick();
        assert!(sent
            .iter()
            .all(|e| !matches!(e.msg, Message::CheckpointVote(_))));
        assert_eq!(node.dag().ordered().len(), before);
    }
}
