//! On-chain governance: validators sign votes for an action, votes travel
//! inside blocks, and an action is enacted once a strict majority of the
//! current validators has a live vote for it. Because enactment happens
//! while a block is applied, every node makes the same change at the same
//! height.
//!
//! A majority is not enough on its own. Every node also enforces the
//! [`GovLimits`] fixed in the genesis when it enacts: the validator set never
//! shrinks below `min_validators`, at most one validator is removed per
//! `removal_window_blocks`, and only addresses on the on-chain allowlist can
//! be added. These are the same limits the Python policy applies, but here
//! they hold even for votes signed outside any policy.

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
/// Smallest validator set governance may leave: `n >= 3f + 1` with `f >= 1`.
pub const DEFAULT_MIN_VALIDATORS: usize = 4;
/// Blocks that must pass after one removal before the next is enacted.
pub const DEFAULT_REMOVAL_WINDOW_BLOCKS: u64 = 100;

/// Limits on governance that every node enforces while enacting. Part of the
/// genesis: all nodes must use the same values.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GovLimits {
    /// A removal that would leave fewer validators than this is refused.
    pub min_validators: usize,
    /// After a removal enacted at height `h`, the next removal waits until
    /// height `h + removal_window_blocks`.
    pub removal_window_blocks: u64,
    /// Addresses that `AddValidator` may add. Changed only by the
    /// `AllowValidator` and `DisallowValidator` actions.
    pub validator_allowlist: Vec<Address>,
}

impl Default for GovLimits {
    fn default() -> Self {
        GovLimits {
            min_validators: DEFAULT_MIN_VALIDATORS,
            removal_window_blocks: DEFAULT_REMOVAL_WINDOW_BLOCKS,
            validator_allowlist: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GovAction {
    SetFeeFloor {
        floor: u64,
    },
    AddValidator {
        address: Address,
    },
    RemoveValidator {
        address: Address,
    },
    /// Put an address on the allowlist `AddValidator` checks.
    AllowValidator {
        address: Address,
    },
    /// Take an address off that allowlist.
    DisallowValidator {
        address: Address,
    },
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
            GovAction::AllowValidator { address } => {
                out.push(4);
                out.extend_from_slice(&address.0);
            }
            GovAction::DisallowValidator { address } => {
                out.push(5);
                out.extend_from_slice(&address.0);
            }
        }
        out
    }

    /// Bytes that identify the action inside other signed messages (for
    /// example an approver's approval).
    pub fn signing_bytes(&self) -> Vec<u8> {
        self.canonical_bytes()
    }

    /// Whether the action changes who validates: adding or removing a
    /// validator, or changing which addresses may be added.
    pub fn changes_validator_set(&self) -> bool {
        !matches!(self, GovAction::SetFeeFloor { .. })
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
    limits: GovLimits,
    allowlist: BTreeSet<Address>,
    /// Height of the last enacted removal.
    last_removal: Option<u64>,
}

/// Why an action cannot be enacted now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Never, as things stand: the proposal is dropped with an event.
    Refused(String),
    /// Not before `until`: the proposal stays pending while its votes live.
    Deferred { until: u64 },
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
    /// Governance for a new chain, with the genesis limits and allowlist.
    pub fn new(limits: GovLimits) -> Self {
        Governance {
            allowlist: limits.validator_allowlist.iter().copied().collect(),
            limits,
            ..Default::default()
        }
    }

    pub fn limits(&self) -> &GovLimits {
        &self.limits
    }

    /// Addresses `AddValidator` may add, in address order.
    pub fn allowlist(&self) -> impl Iterator<Item = &Address> {
        self.allowlist.iter()
    }

    pub fn last_removal(&self) -> Option<u64> {
        self.last_removal
    }

    /// Whether `action` could be enacted at `height` with `validators` in
    /// force, under the on-chain limits. Nodes use it to refuse a proposal
    /// before signing a vote; enactment applies the same rules.
    pub fn check_action(
        &self,
        action: &GovAction,
        validators: &ValidatorSet,
        height: u64,
    ) -> std::result::Result<(), Refusal> {
        let refuse = |why: String| Err(Refusal::Refused(why));
        match action {
            GovAction::SetFeeFloor { floor } => {
                if *floor == 0 {
                    return refuse("the fee floor must be at least 1".into());
                }
            }
            GovAction::AddValidator { address } => {
                if validators.contains(address) {
                    return refuse(format!("{address} is already a validator"));
                }
                if !self.allowlist.contains(address) {
                    return refuse(format!(
                        "{address} is not on the on-chain validator allowlist"
                    ));
                }
            }
            GovAction::RemoveValidator { address } => {
                if !validators.contains(address) {
                    return refuse(format!("{address} is not a validator"));
                }
                let min = self.limits.min_validators.max(1);
                if validators.len() <= min {
                    return refuse(format!(
                        "removing it would leave {} validators, below the minimum of {min}",
                        validators.len() - 1
                    ));
                }
                if let Some(last) = self.last_removal {
                    let until = last.saturating_add(self.limits.removal_window_blocks);
                    if height < until {
                        return Err(Refusal::Deferred { until });
                    }
                }
            }
            GovAction::AllowValidator { address } => {
                if self.allowlist.contains(address) {
                    return refuse(format!("{address} is already on the allowlist"));
                }
            }
            GovAction::DisallowValidator { address } => {
                if !self.allowlist.contains(address) {
                    return refuse(format!("{address} is not on the allowlist"));
                }
            }
        }
        Ok(())
    }

    /// Record a vote without checking its signature: lets tests drive
    /// enactment through many random blocks without signing each vote.
    #[cfg(test)]
    fn record_unsigned(&mut self, action: &GovAction, voter: Address, expires_at: u64) {
        let p = self.pending.entry(action.id()).or_insert_with(|| Proposal {
            action: action.clone(),
            votes: BTreeMap::new(),
        });
        let e = p.votes.entry(voter).or_insert(0);
        *e = (*e).max(expires_at);
    }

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
    /// the validators in force for this block and passes the on-chain
    /// limits, then drop expired votes and votes from validators no longer
    /// in the set. A proposal the limits refuse is dropped with an event; a
    /// removal inside the removal window stays pending until the window
    /// ends or its votes expire. Proposals are handled in id order, so every
    /// node reaches the same result.
    pub fn enact(&mut self, height: u64, validators: &mut ValidatorSet, fee_floor: &mut u64) {
        let snapshot = validators.clone();
        let needed = votes_needed(snapshot.len());
        let ready: Vec<Hash> = self
            .pending
            .iter()
            .filter(|(_, p)| live_voters(p, &snapshot, height).len() >= needed)
            .map(|(id, _)| *id)
            .collect();
        for id in ready {
            // checked against the set as earlier proposals in this block left it
            let check = self.check_action(&self.pending[&id].action, validators, height);
            if let Err(Refusal::Deferred { .. }) = check {
                continue;
            }
            let p = self.pending.remove(&id).expect("ready proposal exists");
            let voters = live_voters(&p, &snapshot, height);
            let result: std::result::Result<(), String> = match check {
                Err(Refusal::Refused(why)) => Err(why),
                Err(Refusal::Deferred { .. }) => unreachable!("deferred proposals stay pending"),
                Ok(()) => match &p.action {
                    GovAction::SetFeeFloor { floor } => {
                        *fee_floor = *floor;
                        Ok(())
                    }
                    GovAction::AddValidator { address } => {
                        validators.add(*address).map_err(|e| e.to_string())
                    }
                    GovAction::RemoveValidator { address } => {
                        let r = validators.remove(address).map_err(|e| e.to_string());
                        if r.is_ok() {
                            self.last_removal = Some(height);
                        }
                        r
                    }
                    GovAction::AllowValidator { address } => {
                        self.allowlist.insert(*address);
                        Ok(())
                    }
                    GovAction::DisallowValidator { address } => {
                        self.allowlist.remove(address);
                        Ok(())
                    }
                },
            };
            self.events.push(GovEvent {
                height,
                action: p.action,
                voters,
                enacted: result.is_ok(),
                error: result.err(),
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
        let act = GovAction::SetFeeFloor { floor: 7 };
        let votes: Vec<_> = k[..2]
            .iter()
            .map(|kp| GovVote::new_signed(kp, act.clone(), 10))
            .collect();
        g.record_votes(&votes, &vals, 1).unwrap();
        g.enact(1, &mut vals, &mut floor);
        assert_eq!(floor, 1, "2 of 5 is not a majority");
        g.record_votes(&[GovVote::new_signed(&k[2], act.clone(), 10)], &vals, 2)
            .unwrap();
        g.enact(2, &mut vals, &mut floor);
        assert_eq!(floor, 7);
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
        g.enact(1, &mut vals, &mut floor);
        g.enact(2, &mut vals, &mut floor);
        g.enact(3, &mut vals, &mut floor);
        // the vote expired after block 3
        g.record_votes(&[GovVote::new_signed(&k[1], act, 10)], &vals, 4)
            .unwrap();
        g.enact(4, &mut vals, &mut floor);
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
        g.enact(1, &mut vals, &mut floor);
        assert_eq!(vals.len(), 1);
        let ev = &g.events()[0];
        assert!(!ev.enacted);
        assert!(ev.error.as_deref().unwrap().contains("below the minimum"));
    }

    fn vote_all(
        g: &mut Governance,
        keys: &[&Keypair],
        act: &GovAction,
        vals: &ValidatorSet,
        h: u64,
    ) {
        let votes: Vec<_> = keys
            .iter()
            .map(|k| GovVote::new_signed(k, act.clone(), h + 50))
            .collect();
        g.record_votes(&votes, vals, h).unwrap();
    }

    #[test]
    fn a_majority_cannot_remove_below_the_minimum() {
        let k = kps(4);
        let mut vals = set(&k);
        let mut floor = 1;
        let mut g = Governance::new(GovLimits::default());
        let act = GovAction::RemoveValidator {
            address: k[3].address(),
        };
        let all: Vec<&Keypair> = k.iter().collect();
        vote_all(&mut g, &all, &act, &vals, 1);
        g.enact(1, &mut vals, &mut floor);
        assert_eq!(vals.len(), 4, "4 is the minimum, so nobody is removed");
        let ev = &g.events()[0];
        assert!(!ev.enacted);
        assert_eq!(ev.voters.len(), 4);
        assert!(
            ev.error
                .as_deref()
                .unwrap()
                .contains("below the minimum of 4"),
            "{:?}",
            ev.error
        );
        assert_eq!(g.pending().count(), 0, "a refused proposal is dropped");
        assert!(matches!(
            g.check_action(&act, &vals, 2),
            Err(Refusal::Refused(_))
        ));
    }

    #[test]
    fn a_second_removal_inside_the_window_waits() {
        let k = kps(6);
        let mut vals = set(&k);
        let mut floor = 1;
        let limits = GovLimits {
            removal_window_blocks: 10,
            ..GovLimits::default()
        };
        let mut g = Governance::new(limits);
        let a = GovAction::RemoveValidator {
            address: k[4].address(),
        };
        let b = GovAction::RemoveValidator {
            address: k[5].address(),
        };
        let voters: Vec<&Keypair> = k[..4].iter().collect();
        vote_all(&mut g, &voters, &a, &vals, 1);
        vote_all(&mut g, &voters, &b, &vals, 1);
        g.enact(1, &mut vals, &mut floor);
        assert_eq!(vals.len(), 5, "only one removal per window");
        assert_eq!(g.events().len(), 1);
        assert_eq!(g.last_removal(), Some(1));
        assert_eq!(g.pending().count(), 1, "the other one waits");
        for h in 2..11 {
            g.enact(h, &mut vals, &mut floor);
            assert_eq!(vals.len(), 5, "still inside the window at {h}");
        }
        assert!(matches!(
            g.check_action(&b, &vals, 10),
            Err(Refusal::Deferred { until: 11 })
        ));
        g.enact(11, &mut vals, &mut floor);
        assert_eq!(vals.len(), 4, "the window ended at height 11");
        assert!(g.events().iter().all(|e| e.enacted));
        assert_eq!(g.last_removal(), Some(11));
    }

    #[test]
    fn only_allowlisted_addresses_are_added() {
        let k = kps(4);
        let mut vals = set(&k);
        let mut floor = 1;
        let newcomer = Keypair::insecure_from_label("newcomer").address();
        let mut g = Governance::new(GovLimits::default());
        let all: Vec<&Keypair> = k.iter().collect();
        let add = GovAction::AddValidator { address: newcomer };
        vote_all(&mut g, &all, &add, &vals, 1);
        g.enact(1, &mut vals, &mut floor);
        assert!(!vals.contains(&newcomer), "not on the allowlist");
        assert!(g.events()[0]
            .error
            .as_deref()
            .unwrap()
            .contains("not on the on-chain validator allowlist"));
        // the allowlist itself changes only by governance
        let allow = GovAction::AllowValidator { address: newcomer };
        vote_all(&mut g, &all, &allow, &vals, 2);
        g.enact(2, &mut vals, &mut floor);
        assert_eq!(g.allowlist().collect::<Vec<_>>(), vec![&newcomer]);
        vote_all(&mut g, &all, &add, &vals, 3);
        g.enact(3, &mut vals, &mut floor);
        assert!(vals.contains(&newcomer));
    }

    #[test]
    fn genesis_allowlist_is_used() {
        let k = kps(4);
        let newcomer = Keypair::insecure_from_label("newcomer").address();
        let g = Governance::new(GovLimits {
            validator_allowlist: vec![newcomer],
            ..GovLimits::default()
        });
        let add = GovAction::AddValidator { address: newcomer };
        assert_eq!(g.check_action(&add, &set(&k), 1), Ok(()));
    }

    /// Random vote sequences never break the limits: the set never drops
    /// below the minimum, removals are at least a window apart, and only
    /// allowlisted addresses join. A fixed-seed generator keeps it
    /// reproducible without a property-testing dependency.
    #[test]
    fn random_votes_never_break_the_limits() {
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                // xorshift64*
                self.0 ^= self.0 >> 12;
                self.0 ^= self.0 << 25;
                self.0 ^= self.0 >> 27;
                self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
            }
            fn below(&mut self, n: usize) -> usize {
                (self.next() % n as u64) as usize
            }
        }
        let pool = kps(9);
        let window = 3;
        let (mut total_removed, mut total_added, mut total_refused) = (0, 0, 0);
        for seed in 1..=2_000u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
            let start = 4 + rng.below(3);
            let mut vals = set(&pool[..start]);
            let allowed = pool[start + 1].address();
            let limits = GovLimits {
                min_validators: 4,
                removal_window_blocks: window,
                validator_allowlist: vec![allowed],
            };
            let mut g = Governance::new(limits);
            let mut floor = 1;
            let mut removals = Vec::new();
            for h in 1..60u64 {
                let target = pool[rng.below(pool.len())].address();
                let action = match rng.below(4) {
                    0 | 1 => GovAction::RemoveValidator { address: target },
                    2 => GovAction::AddValidator { address: target },
                    _ => GovAction::AllowValidator { address: target },
                };
                for kp in &pool {
                    if vals.contains(&kp.address()) && rng.below(4) != 0 {
                        let expires = h + 1 + rng.below(8) as u64;
                        g.record_unsigned(&action, kp.address(), expires);
                    }
                }
                let before = vals.clone();
                g.enact(h, &mut vals, &mut floor);
                assert!(vals.len() >= 4, "seed {seed}: set fell to {}", vals.len());
                if vals.len() < before.len() {
                    removals.push(h);
                    total_removed += 1;
                }
                total_added += vals
                    .members()
                    .iter()
                    .filter(|v| !before.contains(v))
                    .count();
                for v in vals.members() {
                    let was_allowed = g.allowlist().any(|a| a == v) || *v == allowed;
                    assert!(
                        before.contains(v) || was_allowed,
                        "seed {seed}: {v} joined without being allowlisted"
                    );
                }
            }
            for w in removals.windows(2) {
                assert!(w[1] - w[0] >= window, "seed {seed}: removals at {w:?}");
            }
            total_refused += g.events().iter().filter(|e| !e.enacted).count();
        }
        // the sequences really exercise the limits
        assert!(total_removed > 100 && total_added > 100 && total_refused > 100);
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
