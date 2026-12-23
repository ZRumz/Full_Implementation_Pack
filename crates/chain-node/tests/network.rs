//! Multi-node tests over real localhost TCP connections.

use std::net::SocketAddr;
use std::time::Duration;

use chain_core::{Address, GenesisConfig, GovAction, GovVote, Keypair, Transaction};
use chain_node::protocol::{read_message, write_message, Message};
use chain_node::{Node, NodeConfig};
use tokio::net::TcpStream;
use tokio::time::{sleep, Instant};

const SLOT_MS: u64 = 60;

fn any_port() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn key(i: usize) -> Keypair {
    Keypair::insecure_from_label(&format!("v{i}"))
}

fn genesis(n_validators: usize) -> GenesisConfig {
    let alice = Keypair::insecure_from_label("alice");
    let vals = (0..n_validators).map(|i| key(i).address()).collect();
    let mut g = GenesisConfig::new(vals, vec![(alice.address(), 1_000)]);
    g.slot_ms = SLOT_MS;
    g
}

async fn start(g: &GenesisConfig, validator: Option<usize>, peers: Vec<SocketAddr>) -> Node {
    let mut cfg = NodeConfig::new(any_port(), g.clone());
    cfg.peers = peers;
    cfg.validator = validator.map(key);
    Node::start(cfg).await.unwrap()
}

async fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        sleep(Duration::from_millis(20)).await;
    }
}

fn bob() -> Address {
    Keypair::insecure_from_label("bob").address()
}

/// Every node holds the same block at each height up to `upto`.
fn assert_same_chain(nodes: &[&Node], upto: u64) {
    for h in 1..=upto {
        let hashes: Vec<_> = nodes
            .iter()
            .map(|n| n.with_chain(|c| c.block(h).map(|b| b.hash())))
            .collect();
        assert!(
            hashes.windows(2).all(|w| w[0] == w[1]),
            "nodes differ at height {h}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_validators_agree_and_late_node_syncs() {
    let alice = Keypair::insecure_from_label("alice");
    let g = genesis(3);
    // A line, so gossip has to be relayed: a <- b <- c
    let a = start(&g, Some(0), vec![]).await;
    let b = start(&g, Some(1), vec![a.local_addr()]).await;
    let c = start(&g, Some(2), vec![b.local_addr()]).await;
    wait_for("peers", || a.peer_count() == 1 && c.peer_count() == 1).await;

    c.submit_transaction(Transaction::new_signed(&alice, bob(), 250, 5, 0))
        .unwrap();
    wait_for("transfer on every node", || {
        [&a, &b, &c]
            .iter()
            .all(|n| n.with_chain(|ch| ch.ledger().account(&bob()).balance) == 250)
    })
    .await;
    wait_for("height 10", || {
        [&a, &b, &c].iter().all(|n| n.height() >= 10)
    })
    .await;
    // The newest block or two may still be in flight; everything below is
    // settled.
    assert_same_chain(&[&a, &b, &c], 8);

    let d = start(&g, None, vec![a.local_addr()]).await;
    let target = a.height();
    wait_for("late node sync", || d.height() >= target).await;
    assert_same_chain(&[&a, &d], target - 2);
    assert_eq!(d.with_chain(|ch| ch.ledger().account(&bob()).balance), 250);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chain_survives_an_offline_validator_and_votes_it_out() {
    let g = genesis(3);
    // v2 never starts
    let a = start(&g, Some(0), vec![]).await;
    let b = start(&g, Some(1), vec![a.local_addr()]).await;
    wait_for("peers", || a.peer_count() == 1).await;
    wait_for("blocks without v2", || a.height() >= 6 && b.height() >= 6).await;
    let v2 = key(2).address();
    wait_for("v2 marked absent", || {
        a.metrics().missed_in_a_row.get(&v2).copied().unwrap_or(0) >= 2
    })
    .await;

    // each online validator votes, through its own node
    let action = GovAction::RemoveValidator { address: v2 };
    let expires = a.height() + 50;
    a.submit_vote(GovVote::new_signed(&key(0), action.clone(), expires))
        .unwrap();
    b.submit_vote(GovVote::new_signed(&key(1), action.clone(), expires))
        .unwrap();
    wait_for("removal enacted on both nodes", || {
        [&a, &b]
            .iter()
            .all(|n| !n.metrics().validators.contains(&v2))
    })
    .await;
    let ev_a = a.metrics().governance_events.last().cloned().unwrap();
    let ev_b = b.metrics().governance_events.last().cloned().unwrap();
    assert!(ev_a.enacted);
    assert_eq!(ev_a.action, action);
    assert_eq!(
        ev_a.height, ev_b.height,
        "enacted at the same height everywhere"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitioned_nodes_converge_after_reconnecting() {
    let g = genesis(2);
    let a = start(&g, Some(0), vec![]).await;
    let b = start(&g, Some(1), vec![]).await;
    // apart, each builds its own branch from its own slots
    wait_for("both branches grow", || a.height() >= 4 && b.height() >= 4).await;
    assert_ne!(
        a.with_chain(|c| c.block(1).unwrap().hash()),
        b.with_chain(|c| c.block(1).unwrap().hash())
    );
    a.connect(b.local_addr());
    wait_for("same tip", || {
        let (ta, tb) = (a.metrics(), b.metrics());
        ta.height > 8 && ta.height == tb.height && ta.tip_hash == tb.tip_hash
    })
    .await;
    assert_same_chain(&[&a, &b], a.height() - 1);
}

#[tokio::test]
async fn peers_on_another_chain_are_dropped() {
    let a = start(&genesis(3), None, vec![]).await;
    let mut other = genesis(3);
    other.allocations.push((bob(), 1));
    let e = start(&other, None, vec![a.local_addr()]).await;
    sleep(Duration::from_millis(500)).await;
    assert_eq!(a.peer_count(), 0);
    assert_eq!(e.peer_count(), 0);
}

#[tokio::test]
async fn clients_can_read_and_submit_but_not_gossip_before_hello() {
    let alice = Keypair::insecure_from_label("alice");
    let a = start(&genesis(3), None, vec![]).await;

    let mut s = TcpStream::connect(a.local_addr()).await.unwrap();
    // the node opens with its Hello
    assert!(matches!(
        read_message(&mut s).await.unwrap(),
        Message::Hello { .. }
    ));

    write_message(&mut s, &Message::GetMetrics).await.unwrap();
    match read_message(&mut s).await.unwrap() {
        Message::Metrics { metrics } => assert_eq!(metrics.height, 0),
        other => panic!("expected metrics, got {other:?}"),
    }

    let vote = GovVote::new_signed(&key(0), GovAction::SetFeeFloor { floor: 5 }, 10);
    let id = vote.id();
    write_message(&mut s, &Message::SubmitVote { vote: vote.clone() })
        .await
        .unwrap();
    assert_eq!(
        read_message(&mut s).await.unwrap(),
        Message::Submitted { id }
    );
    write_message(&mut s, &Message::SubmitVote { vote })
        .await
        .unwrap();
    assert!(matches!(
        read_message(&mut s).await.unwrap(),
        Message::Rejected { .. }
    ));
    assert_eq!(a.metrics().pending_votes, 1);

    let tx = Transaction::new_signed(&alice, bob(), 1, 1, 0);
    write_message(&mut s, &Message::Tx { tx }).await.unwrap();
    // peer gossip before hello closes the connection; the tx is not taken
    assert!(read_message(&mut s).await.is_err());
    assert_eq!(a.metrics().mempool_size, 0);
}
