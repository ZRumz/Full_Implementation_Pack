//! Multi-node tests over real localhost TCP connections.

use std::net::SocketAddr;
use std::time::Duration;

use chain_core::{Address, GenesisConfig, Keypair, Transaction};
use chain_node::protocol::{read_message, write_message, Message};
use chain_node::{Node, NodeConfig};
use tokio::net::TcpStream;
use tokio::time::{sleep, Instant};

const SLOT: Duration = Duration::from_millis(40);

fn any_port() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn genesis(alice: &Keypair) -> GenesisConfig {
    let vals = (0..3)
        .map(|i| Keypair::insecure_from_label(&format!("v{i}")).address())
        .collect();
    GenesisConfig::new(vals, vec![(alice.address(), 1_000)])
}

async fn start(g: &GenesisConfig, key: Option<&str>, peers: Vec<SocketAddr>) -> Node {
    let mut cfg = NodeConfig::new(any_port(), g.clone());
    cfg.peers = peers;
    cfg.validator = key.map(Keypair::insecure_from_label);
    cfg.slot = SLOT;
    Node::start(cfg).await.unwrap()
}

async fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        sleep(Duration::from_millis(20)).await;
    }
}

fn bob() -> Address {
    Keypair::insecure_from_label("bob").address()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_validators_agree_and_late_node_syncs() {
    let alice = Keypair::insecure_from_label("alice");
    let g = genesis(&alice);
    // A line, so gossip has to be relayed: a <- b <- c
    let a = start(&g, Some("v0"), vec![]).await;
    let b = start(&g, Some("v1"), vec![a.local_addr()]).await;
    let c = start(&g, Some("v2"), vec![b.local_addr()]).await;
    wait_for("peers", || a.peer_count() == 1 && c.peer_count() == 1).await;

    // submitted at one end, included by whichever validator's turn it is
    c.submit_transaction(Transaction::new_signed(&alice, bob(), 250, 5, 0))
        .unwrap();
    wait_for("transfer on every node", || {
        [&a, &b, &c]
            .iter()
            .all(|n| n.with_chain(|ch| ch.ledger().account(&bob()).balance) == 250)
    })
    .await;
    wait_for("height 9", || [&a, &b, &c].iter().all(|n| n.height() >= 9)).await;

    // every node holds the same block at each height
    for h in 1..=9 {
        let hashes: Vec<_> = [&a, &b, &c]
            .iter()
            .map(|n| n.with_chain(|ch| ch.block(h).unwrap().hash()))
            .collect();
        assert!(
            hashes.windows(2).all(|w| w[0] == w[1]),
            "fork at height {h}"
        );
    }

    // a non-validating node joining later catches up through GetBlocks
    let d = start(&g, None, vec![a.local_addr()]).await;
    let target = a.height();
    wait_for("late node sync", || d.height() >= target).await;
    assert_eq!(
        d.with_chain(|ch| ch.block(target).unwrap().hash()),
        a.with_chain(|ch| ch.block(target).unwrap().hash())
    );
    assert_eq!(d.with_chain(|ch| ch.ledger().account(&bob()).balance), 250);
}

#[tokio::test]
async fn peers_on_another_chain_are_dropped() {
    let alice = Keypair::insecure_from_label("alice");
    let a = start(&genesis(&alice), None, vec![]).await;
    let mut other = genesis(&alice);
    other.allocations.push((bob(), 1));
    let e = start(&other, None, vec![a.local_addr()]).await;
    sleep(Duration::from_millis(500)).await;
    assert_eq!(a.peer_count(), 0);
    assert_eq!(e.peer_count(), 0);
}

#[tokio::test]
async fn metrics_without_handshake_and_gossip_before_hello_is_refused() {
    let alice = Keypair::insecure_from_label("alice");
    let a = start(&genesis(&alice), None, vec![]).await;

    let mut s = TcpStream::connect(a.local_addr()).await.unwrap();
    write_message(&mut s, &Message::GetMetrics).await.unwrap();
    // the node opens with its Hello, then answers
    assert!(matches!(
        read_message(&mut s).await.unwrap(),
        Message::Hello { .. }
    ));
    match read_message(&mut s).await.unwrap() {
        Message::Metrics { metrics } => assert_eq!(metrics.height, 0),
        other => panic!("expected metrics, got {other:?}"),
    }

    let tx = Transaction::new_signed(&alice, bob(), 1, 1, 0);
    write_message(&mut s, &Message::Tx { tx }).await.unwrap();
    // connection is closed and the transaction was not taken
    assert!(read_message(&mut s).await.is_err());
    assert_eq!(a.metrics().mempool_size, 0);
}
