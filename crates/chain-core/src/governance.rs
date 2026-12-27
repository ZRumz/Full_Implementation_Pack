//! On-chain governance: validators sign votes for an action, votes travel
//! inside blocks, and an action is enacted once a strict majority of the
//! current validators has a live vote for it. Because enactment happens
//! while a block is applied, every node makes the same change at the same
//! height.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::consensus::ValidatorSet;
use crate::crypto::{Address, Hash, Keypair};
use crate::error::{ChainError, Result};
use crate::tx::hex_bytes;

/// A vote may stay live for at most this many blocks past the block that
/// includes it, so old votes cannot linger and be counted years later.
pub const MAX_VOTE_TTL: u64 = 1_000;
/// Most votes one block may carry.
pub const MAX_BLOCK_VOTES: usize = 64;
/// Governance outcomes kept in state for agents and auditors to read.
pub const MAX_GOV_EVENTS: usize = 32;

/// Limits on governance, fixed at genesis. Every enactment is checked
/// against them, so a majority cannot move the chain outside them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovRules {
    pub min_fee_floor: u64,
    pub max_fee_floor: u64,
    /// One change may at most multiply or divide the fee floor by this.
    pub max_fee_step_factor: u64,
    /// A removal may not leave fewer validators than this.
    pub min_validators: usize,
    /// Only these addresses may be added. Empty means no additions at all.
    pub validator_allowlist: Vec<Address>,
}

impl Default for GovRules {
    fn default() -> Self {
        GovRules {
            min_fee_floor: 1,
            max_fee_floor: 1_000,
            max_fee_step_factor: 2,
            min_validators: 3,
            validator_allowlist: Vec::new(),
        }
    }
}

impl GovRules {
    /// Reject rules that could never be satisfied, so a bad genesis fails at
    /// startup instead of silently blocking every change.
    pub fn validate(&self) -> Result<()> {
        if self.min_fee_floor == 0 || self.min_fee_floor > self.max_fee_floor {
            return Err(ChainError::InvalidGenesis(
                "fee floor range must be non-empty and start above zero".into(),
            ));
        }
        if self.max_fee_step_factor == 0 {
            return Err(ChainError::InvalidGenesis(
                "fee step factor must be at least 1".into(),
            ));
        }
        if self.min_validators == 0 {
            return Err(ChainError::InvalidGenesis(
                "min_validators must be at least 1".into(),
            ));
        }
        Ok(())
    }

    /// Whether `action` may be enacted now, given the validator set and fee
    /// floor in force.
    fn check(&self, action: &GovAction, validators: &ValidatorSet, fee_floor: u64) -> Result<()> {
        match action {
            GovAction::SetFeeFloor { floor } => {
                if *floor < self.min_fee_floor || *floor > self.max_fee_floor {
                    return Err(ChainError::GovRuleViolated(format!(
                        "fee floor {floor} is outside [{}, {}]",
                        self.min_fee_floor, self.max_fee_floor
                    )));
                }
                // Same rule as the Python policy: compare against at least 1.
                let cur = u128::from(fee_floor.max(1));
                let new = u128::from(*floor);
                let f = u128::from(self.max_fee_step_factor);
                if new > cur * f || cur > new * f {
                    return Err(ChainError::GovRuleViolated(format!(
                        "fee floor step from {fee_floor} to {floor} is more than x{}",
                        self.max_fee_step_factor
                    )));
                }
                Ok(())
            }
            GovAction::AddValidator { address } => {
                if self.validator_allowlist.contains(address) {
                    Ok(())
                } else {
                    Err(ChainError::GovRuleViolated(format!(
                        "{} is not on the validator allowlist",
                        address.to_hex()
                    )))
                }
            }
            GovAction::RemoveValidator { address } => {
                if validators.contains(address)
                    && validators.len().saturating_sub(1) < self.min_validators
                {
                    return Err(ChainError::GovRuleViolated(format!(
                        "removing a validator would leave fewer than {}",
                        self.min_validators
                    )));
                }
                Ok(())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GovAction {
    SetFeeFloor { floor: u64 },
    AddValidator { address: Address },
    RemoveValidator { address: Address },
}

impl GovAction {
    fn canonical_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(41);
        match self {
            GovAction::SetFeeFloor { floor } => {
                out.push(1);
                out.extend_from_slice(&floor.to_be_bytes());
            }
            GovAction::AddValidator { address } => {
                out.push(2);
                out.extend_from_slice(&address.0);
            }
            GovAction::RemoveValidator { address } => {
                out.push(3);
                out.extend_from_slice(&address.0);
            }
        }
        out
    }

    /// Identifies the proposal: votes for the same action count together.
    pub fn id(&self) -> Hash {
        let mut b = b"agentnet/gov-action/v1".to_vec();
        b.extend_from_slice(&self.canonical_bytes());
        Hash::digest(&b)
    }
}

/// A validator's signed vote for `action`, live through block
/// `expires_at` (inclusive).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovVote {
    pub action: GovAction,
    pub voter: Address,
    pub expires_at: u64,
    #[serde(with = "hex_bytes")]
    pub signature: Vec<u8>,
}

impl GovVote {
    pub fn new_signed(kp: &Keypair, action: GovAction, expires_at: u64) -> Self {
        let mut v = GovVote {
            action,
            voter: kp.address(),
            expires_at,
            signature: vec![],
        };
        v.signature = kp.sign(&v.signing_bytes());
        v
    }

    pub fn signing_bytes(&self) -> Vec<u8> {
        let mut out = b"agentnet/vote/v1".to_vec();
        out.extend_from_slice(&self.action.canonical_bytes());
        out.extend_from_slice(&self.voter.0);
        out.extend_from_slice(&self.expires_at.to_be_bytes());
        out
    }

    pub fn id(&self) -> Hash {
        let mut b = self.signing_bytes();
        b.extend_from_slice(&self.signature);
        Hash::digest(&b)
    }

    pub fn verify_signature(&self) -> Result<()> {
        self.voter.verify(&self.signing_bytes(), &self.signature)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proposal {
    pub action: GovAction,
    /// Voter → last block through which the vote is live.
    pub votes: BTreeMap<Address, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovEvent {
    pub height: u64,
    pub action: GovAction,
    pub voters: Vec<Address>,
    pub enacted: bool,
    /// Why enactment failed (for example, removing the last validator).
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Governance {
    pending: BTreeMap<Hash, Proposal>,
    events: Vec<GovEvent>,
}

/// Votes needed to pass with `n` validators: a strict majority.
pub fn votes_needed(n: usize) -> usize {
    n / 2 + 1
}

/// Whether `v` may be included in a block at `height` whose parent's
/// validator set is `validators`: valid signature, voter is a validator, not
/// expired, and not live further ahead than `MAX_VOTE_TTL`.
pub fn check_vote(v: &GovVote, validators: &ValidatorSet, height: u64) -> Result<()> {
    v.verify_signature()?;
    if !validators.contains(&v.voter) {
        return Err(ChainError::NotValidator(v.voter.to_hex()));
    }
    if v.expires_at < height {
        return Err(ChainError::VoteExpired {
            expires_at: v.expires_at,
            height,
        });
    }
    if v.expires_at > height + MAX_VOTE_TTL {
        return Err(ChainError::VoteTtlTooLong { max: MAX_VOTE_TTL });
    }
    Ok(())
}

impl Governance {
    pub fn pending(&self) -> impl Iterator<Item = &Proposal> {
        self.pending.values()
    }

    pub fn events(&self) -> &[GovEvent] {
        &self.events
    }

    /// Whether `voter` already has a vote for `action` that is live at least
    /// through `expires_at`, making a new vote redundant.
    pub fn has_vote(&self, action: &GovAction, voter: &Address, expires_at: u64) -> bool {
        self.pending
            .get(&action.id())
            .and_then(|p| p.votes.get(voter))
            .is_some_and(|e| *e >= expires_at)
    }

    /// Check and record the votes carried by the block at `height`.
    /// `validators` is the set in force for that block.
    pub fn record_votes(
        &mut self,
        votes: &[GovVote],
        validators: &ValidatorSet,
        height: u64,
    ) -> Result<()> {
        if votes.len() > MAX_BLOCK_VOTES {
            return Err(ChainError::TooManyVotes {
                got: votes.len(),
                max: MAX_BLOCK_VOTES,
            });
        }
        // Check every vote before recording any, so a block with one bad
        // vote leaves governance untouched.
        let mut in_block = BTreeSet::new();
        for v in votes {
            check_vote(v, validators, height)?;
            if !in_block.insert((v.action.id(), v.voter)) {
                return Err(ChainError::DuplicateVote);
            }
        }
        for v in votes {
            let id = v.action.id();
            let p = self.pending.entry(id).or_insert_with(|| Proposal {
                action: v.action.clone(),
                votes: BTreeMap::new(),
            });
            let e = p.votes.entry(v.voter).or_insert(0);
            *e = (*e).max(v.expires_at);
        }
        Ok(())
    }

    /// Enact every proposal that has a strict majority of live votes from
    /// the validators in force for this block, then drop expired votes and
    /// votes from validators no longer in the set. Proposals are handled in
    /// id order, so every node reaches the same result.
    pub fn enact(
        &mut self,
        height: u64,
        validators: &mut ValidatorSet,
        fee_floor: &mut u64,
        rules: &GovRules,
    ) {
        let snapshot = validators.clone();
        let needed = votes_needed(snapshot.len());
        let ready: Vec<Hash> = self
            .pending
            .iter()
            .filter(|(_, p)| live_voters(p, &snapshot, height).len() >= needed)
            .map(|(id, _)| *id)
            .collect();
        for id in ready {
            let p = self.pending.remove(&id).expect("ready proposal exists");
            let voters = live_voters(&p, &snapshot, height);
            let result = rules
                .check(&p.action, validators, *fee_floor)
                .and_then(|()| match &p.action {
                    GovAction::SetFeeFloor { floor } => {
                        *fee_floor = *floor;
                        Ok(())
                    }
                    GovAction::AddValidator { address } => validators.add(*address),
                    GovAction::RemoveValidator { address } => validators.remove(address),
                });
            self.events.push(GovEvent {
                height,
                action: p.action,
                voters,
                enacted: result.is_ok(),
                error: result.err().map(|e| e.to_string()),
            });
        }
        if self.events.len() > MAX_GOV_EVENTS {
            let excess = self.events.len() - MAX_GOV_EVENTS;
            self.events.drain(..excess);
        }
        for p in self.pending.values_mut() {
            p.votes
                .retain(|voter, exp| *exp > height && validators.contains(voter));
        }
        self.pending.retain(|_, p| !p.votes.is_empty());
    }
}

fn live_voters(p: &Proposal, validators: &ValidatorSet, height: u64) -> Vec<Address> {
    p.votes
        .iter()
        .filter(|(v, exp)| **exp >= height && validators.contains(v))
        .map(|(v, _)| *v)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kps(n: usize) -> Vec<Keypair> {
        (0..n)
            .map(|i| Keypair::insecure_from_label(&format!("g{i}")))
            .collect()
    }

    fn set(k: &[Keypair]) -> ValidatorSet {
        ValidatorSet::new(k.iter().map(|k| k.address()).collect()).unwrap()
    }

    #[test]
    fn majority_enacts_once() {
        let k = kps(5);
        let mut vals = set(&k);
        let mut floor = 1;
        let mut g = Governance::default();
        let act = GovAction::SetFeeFloor { floor: 2 };
        let votes: Vec<_> = k[..2]
            .iter()
            .map(|kp| GovVote::new_signed(kp, act.clone(), 10))
            .collect();
        g.record_votes(&votes, &vals, 1).unwrap();
        g.enact(1, &mut vals, &mut floor, &GovRules::default());
        assert_eq!(floor, 1, "2 of 5 is not a majority");
        g.record_votes(&[GovVote::new_signed(&k[2], act.clone(), 10)], &vals, 2)
            .unwrap();
        g.enact(2, &mut vals, &mut floor, &GovRules::default());
        assert_eq!(floor, 2);
        assert_eq!(g.events().len(), 1);
        assert!(g.events()[0].enacted);
        assert_eq!(g.pending().count(), 0);
    }

    #[test]
    fn a_bad_vote_records_nothing() {
        let keys = kps(3);
        let vals = set(&keys);
        let outsider = Keypair::insecure_from_label("outsider");
        let act = GovAction::SetFeeFloor { floor: 6 };
        let mut g = Governance::default();
        let votes = vec![
            GovVote::new_signed(&keys[0], act.clone(), 10),
            GovVote::new_signed(&outsider, act, 10),
        ];
        assert!(matches!(
            g.record_votes(&votes, &vals, 1),
            Err(ChainError::NotValidator(_))
        ));
        assert_eq!(g, Governance::default());
    }

    #[test]
    fn expired_votes_do_not_count() {
        let k = kps(3);
        let mut vals = set(&k);
        let mut floor = 1;
        let mut g = Governance::default();
        let act = GovAction::SetFeeFloor { floor: 9 };
        g.record_votes(&[GovVote::new_signed(&k[0], act.clone(), 3)], &vals, 1)
            .unwrap();
        g.enact(1, &mut vals, &mut floor, &GovRules::default());
        g.enact(2, &mut vals, &mut floor, &GovRules::default());
        g.enact(3, &mut vals, &mut floor, &GovRules::default());
        // the vote expired after block 3
        g.record_votes(&[GovVote::new_signed(&k[1], act, 10)], &vals, 4)
            .unwrap();
        g.enact(4, &mut vals, &mut floor, &GovRules::default());
        assert_eq!(floor, 1);
    }

    #[test]
    fn vote_rules() {
        let k = kps(3);
        let vals = set(&k);
        let outsider = Keypair::insecure_from_label("outsider");
        let act = GovAction::SetFeeFloor { floor: 2 };
        let mut g = Governance::default();
        assert!(matches!(
            g.record_votes(&[GovVote::new_signed(&outsider, act.clone(), 5)], &vals, 1),
            Err(ChainError::NotValidator(_))
        ));
        assert!(matches!(
            g.record_votes(&[GovVote::new_signed(&k[0], act.clone(), 0)], &vals, 1),
            Err(ChainError::VoteExpired { .. })
        ));
        assert!(matches!(
            g.record_votes(
                &[GovVote::new_signed(&k[0], act.clone(), 2 + MAX_VOTE_TTL)],
                &vals,
                1
            ),
            Err(ChainError::VoteTtlTooLong { .. })
        ));
        let v = GovVote::new_signed(&k[0], act.clone(), 5);
        assert_eq!(
            g.record_votes(&[v.clone(), v.clone()], &vals, 1),
            Err(ChainError::DuplicateVote)
        );
        let mut forged = v;
        forged.expires_at = 6;
        assert_eq!(
            g.record_votes(&[forged], &vals, 1),
            Err(ChainError::InvalidSignature)
        );
    }

    #[test]
    fn removal_failure_is_recorded_not_fatal() {
        let k = kps(1);
        let mut vals = set(&k);
        let mut floor = 1;
        let mut g = Governance::default();
        let act = GovAction::RemoveValidator {
            address: k[0].address(),
        };
        g.record_votes(&[GovVote::new_signed(&k[0], act, 5)], &vals, 1)
            .unwrap();
        g.enact(1, &mut vals, &mut floor, &GovRules::default());
        assert_eq!(vals.len(), 1);
        let ev = &g.events()[0];
        assert!(!ev.enacted);
        assert!(ev.error.is_some(), "the refusal is recorded, not dropped");
    }

    #[test]
    fn action_ids_differ_by_content() {
        let a = Keypair::insecure_from_label("a").address();
        let ids = [
            GovAction::SetFeeFloor { floor: 1 }.id(),
            GovAction::SetFeeFloor { floor: 2 }.id(),
            GovAction::AddValidator { address: a }.id(),
            GovAction::RemoveValidator { address: a }.id(),
        ];
        let unique: BTreeSet<_> = ids.iter().collect();
        assert_eq!(unique.len(), 4);
    }
}
