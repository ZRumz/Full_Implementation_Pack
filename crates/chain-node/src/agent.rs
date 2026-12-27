//! Proposals from management agents.
//!
//! Agents never hold a validator key. An agent sends its node an unsigned
//! [`Message::ProposeAction`](crate::protocol::Message::ProposeAction) with a
//! shared token; the node checks the token, the on-chain governance limits
//! (`Chain::check_proposal`) and, for a change to who validates, the
//! signatures of enough human approvers. Only then does the node sign a vote
//! with its own key. Every proposal, accepted or not, is written to the audit
//! log.

use std::collections::{BTreeSet, VecDeque};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;

use chain_core::{Address, Chain, GovAction, GovVote, Hash, Keypair};
use serde::{Deserialize, Serialize};

const APPROVAL_DOMAIN: &[u8] = b"agentnet/approval/v1";
/// Audit entries kept in memory for `Node::audit_log`.
const AUDIT_IN_MEMORY: usize = 256;

/// A human approver's signature on one action, valid for votes included up
/// to block `expires_at`. Bound to one chain by its genesis hash.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Approval {
    pub approver: Address,
    pub expires_at: u64,
    #[serde(with = "hex_sig")]
    pub signature: Vec<u8>,
}

impl Approval {
    pub fn signing_bytes(genesis: &Hash, action: &GovAction, expires_at: u64) -> Vec<u8> {
        let mut out = APPROVAL_DOMAIN.to_vec();
        out.extend_from_slice(&genesis.0);
        out.extend_from_slice(&action.signing_bytes());
        out.extend_from_slice(&expires_at.to_be_bytes());
        out
    }

    pub fn new_signed(kp: &Keypair, genesis: &Hash, action: &GovAction, expires_at: u64) -> Self {
        Approval {
            approver: kp.address(),
            expires_at,
            signature: kp.sign(&Self::signing_bytes(genesis, action, expires_at)),
        }
    }
}

mod hex_sig {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(b: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&hex::encode(b))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        hex::decode(String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

/// How a node takes agent proposals.
#[derive(Clone)]
pub struct AgentConfig {
    /// Shared secret an agent must send with every proposal.
    pub token: String,
    /// Keys whose approvals count for validator-set changes.
    pub approvers: Vec<Address>,
    /// Approvals needed for such a change; at least 1.
    pub approvals_needed: usize,
    /// Append one JSON line per proposal here.
    pub audit_file: Option<PathBuf>,
}

impl std::fmt::Debug for AgentConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentConfig")
            .field("approvers", &self.approvers)
            .field("approvals_needed", &self.approvals_needed)
            .field("audit_file", &self.audit_file)
            .finish_non_exhaustive()
    }
}

/// One line of the audit log.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEntry {
    pub at_ms: u64,
    /// Chain height when the proposal arrived.
    pub height: u64,
    pub action: Option<GovAction>,
    pub expires_at: u64,
    pub approvers: Vec<Address>,
    /// `signed` or `rejected`.
    pub outcome: String,
    pub reason: Option<String>,
    /// Id of the vote the node signed.
    pub vote: Option<Hash>,
}

pub(crate) struct AgentGate {
    token: Hash,
    signer: Keypair,
    approvers: BTreeSet<Address>,
    approvals_needed: usize,
    audit_file: Option<PathBuf>,
    audit: Mutex<VecDeque<AuditEntry>>,
}

/// A proposal the gate accepted: the vote to admit, and the audit entry to
/// complete once the vote pool answers.
pub(crate) struct Accepted {
    pub vote: GovVote,
    pub entry: AuditEntry,
}

impl AgentGate {
    pub fn new(cfg: AgentConfig, signer: Keypair) -> anyhow::Result<Self> {
        if cfg.token.len() < 16 {
            anyhow::bail!("the agent token must be at least 16 characters");
        }
        let approvers: BTreeSet<Address> = cfg.approvers.into_iter().collect();
        if !approvers.is_empty() && !(1..=approvers.len()).contains(&cfg.approvals_needed) {
            anyhow::bail!(
                "--approvals-needed must be between 1 and the {} approvers",
                approvers.len()
            );
        }
        Ok(AgentGate {
            token: token_digest(&cfg.token),
            signer,
            approvers,
            approvals_needed: cfg.approvals_needed.max(1),
            audit_file: cfg.audit_file,
            audit: Mutex::new(VecDeque::new()),
        })
    }

    /// Check a proposal and, if it passes, sign this node's vote for it.
    /// Returns the vote, or the audit entry of the refusal.
    pub fn review(
        &self,
        chain: &Chain,
        token: &str,
        action: GovAction,
        expires_at: u64,
        approvals: &[Approval],
        now_ms: u64,
    ) -> Result<Accepted, Box<AuditEntry>> {
        let height = chain.height();
        let mut entry = AuditEntry {
            at_ms: now_ms,
            height,
            action: Some(action.clone()),
            expires_at,
            approvers: vec![],
            outcome: "rejected".into(),
            reason: None,
            vote: None,
        };
        let refuse = |mut e: AuditEntry, why: String| {
            e.reason = Some(why);
            Err(Box::new(e))
        };
        if !constant_time_eq(&token_digest(token).0, &self.token.0) {
            entry.action = None;
            return refuse(entry, "unauthorized: wrong agent token".into());
        }
        if expires_at <= height {
            return refuse(
                entry,
                format!("expires_at {expires_at} is not after height {height}"),
            );
        }
        match chain.check_proposal(&action) {
            Ok(()) => {}
            Err(chain_core::governance::Refusal::Refused(why)) => {
                return refuse(entry, format!("refused by the on-chain limits: {why}"));
            }
            Err(chain_core::governance::Refusal::Deferred { until }) => {
                return refuse(
                    entry,
                    format!(
                        "inside the removal window: the next removal can pass at height {until}"
                    ),
                );
            }
        }
        if action.changes_validator_set() {
            match self.check_approvals(chain.genesis_hash(), &action, height, approvals) {
                Ok(who) => entry.approvers = who,
                Err(why) => return refuse(entry, why),
            }
        }
        let vote = GovVote::new_signed(&self.signer, action, expires_at);
        entry.outcome = "signed".into();
        entry.vote = Some(vote.id());
        Ok(Accepted { vote, entry })
    }

    fn check_approvals(
        &self,
        genesis: Hash,
        action: &GovAction,
        height: u64,
        approvals: &[Approval],
    ) -> Result<Vec<Address>, String> {
        if self.approvers.is_empty() {
            return Err(
                "a validator-set change needs human approval, and this node has no approvers \
                 configured (--approvers-file)"
                    .into(),
            );
        }
        let mut ok = BTreeSet::new();
        for a in approvals {
            if !self.approvers.contains(&a.approver) || a.expires_at <= height {
                continue;
            }
            let msg = Approval::signing_bytes(&genesis, action, a.expires_at);
            if a.approver.verify(&msg, &a.signature).is_ok() {
                ok.insert(a.approver);
            }
        }
        if ok.len() < self.approvals_needed {
            return Err(format!(
                "a validator-set change needs {} valid human approvals, got {}",
                self.approvals_needed,
                ok.len()
            ));
        }
        Ok(ok.into_iter().collect())
    }

    /// Record an entry: in memory and, if configured, in the audit file.
    pub fn record(&self, entry: AuditEntry) {
        match serde_json::to_string(&entry) {
            Ok(line) => {
                tracing::info!(target: "audit", "{line}");
                if let Some(path) = &self.audit_file {
                    let written = OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(path)
                        .and_then(|mut f| {
                            writeln!(f, "{line}")?;
                            f.sync_data()
                        });
                    if let Err(e) = written {
                        tracing::error!(path = %path.display(), error = %e, "audit log not written");
                    }
                }
            }
            Err(e) => tracing::error!(error = %e, "audit entry not serialized"),
        }
        let mut log = self.audit.lock().unwrap();
        if log.len() == AUDIT_IN_MEMORY {
            log.pop_front();
        }
        log.push_back(entry);
    }

    pub fn audit_log(&self) -> Vec<AuditEntry> {
        self.audit.lock().unwrap().iter().cloned().collect()
    }
}

fn token_digest(token: &str) -> Hash {
    let mut b = b"agentnet/agent-token/v1".to_vec();
    b.extend_from_slice(token.as_bytes());
    Hash::digest(&b)
}

fn constant_time_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}
