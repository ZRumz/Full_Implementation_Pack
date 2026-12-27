//! Agents propose, nodes sign: the validator key never leaves the node.

use std::net::SocketAddr;
use std::time::Duration;

use chain_core::{GenesisConfig, GovAction, Keypair};
use chain_node::agent::{AgentConfig, Approval};
use chain_node::protocol::{read_message, write_message, Message};
use chain_node::{Node, NodeConfig};
use tokio::net::TcpStream;
use tokio::time::{sleep, Instant};

const SLOT_MS: u64 = 60;
const TOKEN: &str = "agent-token-for-tests";

fn key(i: usize) -> Keypair {
    Keypair::insecure_from_label(&format!("agent-v{i}"))
}

fn approver() -> Keypair {
    Keypair::insecure_from_label("human-approver")
}

fn genesis(n: usize) -> GenesisConfig {
    let mut g = GenesisConfig::new((0..n).map(|i| key(i).address()).collect(), vec![]);
    g.slot_ms = SLOT_MS;
    g.governance.removal_window_blocks = 5;
    g
}

async fn start(
    g: &GenesisConfig,
    i: usize,
    peers: Vec<SocketAddr>,
    audit: Option<std::path::PathBuf>,
) -> Node {
    let mut cfg = NodeConfig::new("127.0.0.1:0".parse().unwrap(), g.clone());
    cfg.peers = peers;
    cfg.validator = Some(key(i));
    cfg.agent = Some(AgentConfig {
        token: TOKEN.into(),
        approvers: vec![approver().address()],
        approvals_needed: 1,
        audit_file: audit,
    });
    Node::start(cfg).await.unwrap()
}

async fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agents_propose_removals_that_nodes_check_sign_and_audit() {
    let g = genesis(5);
    let audit_dir = std::env::temp_dir().join(format!("agentnet-audit-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&audit_dir);
    std::fs::create_dir_all(&audit_dir).unwrap();
    let audit_file = audit_dir.join("audit.jsonl");

    // v4 never starts; four of five validators keep the chain going
    let a = start(&g, 0, vec![], Some(audit_file.clone())).await;
    let mut nodes = vec![a];
    for i in 1..4 {
        let peer = nodes[0].local_addr();
        nodes.push(start(&g, i, vec![peer], None).await);
    }
    wait_for("blocks", || nodes.iter().all(|n| n.height() >= 4)).await;

    let genesis_hash = nodes[0].with_chain(|c| c.genesis_hash());
    let v4 = key(4).address();
    let remove = GovAction::RemoveValidator { address: v4 };
    let expires = nodes[0].height() + 100;

    // a wrong token is refused and audited without the action
    let err = nodes[0]
        .propose_action("wrong-token-wrong-token", remove.clone(), expires, &[])
        .unwrap_err();
    assert!(err.contains("unauthorized"), "{err}");

    // a validator-set change without a human approval is refused
    let err = nodes[0]
        .propose_action(TOKEN, remove.clone(), expires, &[])
        .unwrap_err();
    assert!(err.contains("needs 1 valid human approvals"), "{err}");

    // an approval signed by someone else does not count
    let forged = Approval::new_signed(&key(0), &genesis_hash, &remove, expires);
    let err = nodes[0]
        .propose_action(TOKEN, remove.clone(), expires, &[forged])
        .unwrap_err();
    assert!(err.contains("needs 1 valid human approvals"), "{err}");

    // with the approver's signature every node signs its own vote
    let approval = Approval::new_signed(&approver(), &genesis_hash, &remove, expires);
    for n in &nodes[..3] {
        n.propose_action(
            TOKEN,
            remove.clone(),
            expires,
            std::slice::from_ref(&approval),
        )
        .unwrap();
    }
    wait_for("removal enacted", || {
        nodes.iter().all(|n| !n.metrics().validators.contains(&v4))
    })
    .await;
    let ev = nodes[0]
        .metrics()
        .governance_events
        .last()
        .cloned()
        .unwrap();
    assert!(ev.enacted);
    assert_eq!(ev.action, remove);
    let signers: Vec<_> = nodes[..3]
        .iter()
        .map(|n| n.info().validator.unwrap())
        .collect();
    assert!(
        signers.iter().all(|s| ev.voters.contains(s)),
        "the nodes' own keys voted"
    );

    // the audit log has one line per proposal, the signed one with its approver
    let log = nodes[0].audit_log();
    assert_eq!(log.len(), 4);
    assert_eq!(log[0].outcome, "rejected");
    assert_eq!(log[0].action, None);
    let signed = log.last().unwrap();
    assert_eq!(signed.outcome, "signed");
    assert_eq!(signed.action.as_ref(), Some(&remove));
    assert_eq!(signed.approvers, vec![approver().address()]);
    let lines = std::fs::read_to_string(&audit_file).unwrap();
    assert_eq!(lines.lines().count(), 4);
    assert!(lines
        .lines()
        .last()
        .unwrap()
        .contains("\"outcome\":\"signed\""));

    // four validators is the on-chain minimum: the node refuses before it
    // signs, approval or not
    let v3 = key(3).address();
    let remove_v3 = GovAction::RemoveValidator { address: v3 };
    let expires = nodes[0].height() + 100;
    let ok = Approval::new_signed(&approver(), &genesis_hash, &remove_v3, expires);
    let err = nodes[0]
        .propose_action(TOKEN, remove_v3, expires, &[ok])
        .unwrap_err();
    assert!(err.contains("below the minimum of 4"), "{err}");

    // a fee change needs no approver
    let fee = GovAction::SetFeeFloor { floor: 3 };
    let expires = nodes[0].height() + 100;
    for n in &nodes[..3] {
        n.propose_action(TOKEN, fee.clone(), expires, &[]).unwrap();
    }
    wait_for("fee floor", || {
        nodes.iter().all(|n| n.metrics().fee_floor == 3)
    })
    .await;
}

#[tokio::test]
async fn proposals_over_the_wire_need_no_handshake_and_no_key() {
    let g = genesis(1);
    let mut cfg = NodeConfig::new("127.0.0.1:0".parse().unwrap(), {
        let mut g = g.clone();
        g.governance.min_validators = 1;
        g
    });
    cfg.validator = Some(key(0));
    cfg.agent = Some(AgentConfig {
        token: TOKEN.into(),
        approvers: vec![],
        approvals_needed: 1,
        audit_file: None,
    });
    let node = Node::start(cfg).await.unwrap();
    let mut s = TcpStream::connect(node.local_addr()).await.unwrap();
    let ask = |action: GovAction, token: &str| Message::ProposeAction {
        token: token.into(),
        action,
        expires_at: 50,
        approvals: vec![],
    };
    write_message(&mut s, &ask(GovAction::SetFeeFloor { floor: 2 }, TOKEN))
        .await
        .unwrap();
    let mut answers = vec![];
    while answers.is_empty() {
        match read_message(&mut s).await.unwrap() {
            Message::Hello { .. } => {}
            m => answers.push(m),
        }
    }
    assert!(
        matches!(answers[0], Message::Submitted { .. }),
        "{:?}",
        answers[0]
    );
    let add = GovAction::AddValidator {
        address: key(9).address(),
    };
    write_message(&mut s, &ask(add, TOKEN)).await.unwrap();
    match read_message(&mut s).await.unwrap() {
        Message::Rejected { reason } => assert!(reason.contains("allowlist"), "{reason}"),
        m => panic!("{m:?}"),
    }
}

#[tokio::test]
async fn a_node_without_an_agent_token_refuses_proposals() {
    let mut cfg = NodeConfig::new("127.0.0.1:0".parse().unwrap(), genesis(1));
    cfg.validator = Some(key(0));
    let node = Node::start(cfg).await.unwrap();
    let err = node
        .propose_action(TOKEN, GovAction::SetFeeFloor { floor: 2 }, 50, &[])
        .unwrap_err();
    assert!(err.contains("takes no agent proposals"), "{err}");
    assert!(node.audit_log().is_empty());
}
