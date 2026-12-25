//! DAG gossip over TCP: the stage-3 transport for `chain_core::gossip`.
//!
//! This runs beside the PoA chain protocol in [`crate::node`] and does not
//! replace it. Each validator listens, dials the other validators it knows,
//! and runs one [`GossipNode`] that drives every connection.
//!
//! Connection setup (both sides send first, so neither waits on the other):
//! 1. `Hello { address, set, nonce }`: the sender's validator address, a hash
//!    of the validator set, and a fresh random nonce.
//! 2. `Prove { signature }`: the sender signs the *other* side's nonce with
//!    its validator key. Only a holder of the key can produce it, and the
//!    nonce is fresh, so a recorded session cannot be replayed.
//!
//! A peer that is not in the validator set, that has another set hash, or that
//! fails the proof is disconnected. Every gossip payload is signed by its
//! author, so the transport is only trusted for delivery, not for content.
//!
//! Back-pressure: each peer has a bounded queue. When it is full the message
//! is dropped and counted; gossip retransmits on the next tick, so loss only
//! costs time.

use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, ensure};
use chain_core::consensus::ValidatorSet;
use chain_core::gossip::{Envelope, Message as GossipMessage, Node as GossipNode};
use chain_core::{Address, Hash, Keypair};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{interval, sleep, timeout};
use tracing::{debug, warn};

pub const DAG_PROTOCOL_VERSION: u32 = 1;
/// Largest frame accepted. Bigger frames end the connection before the body is read.
pub const MAX_FRAME: usize = 1 << 20;
/// Outgoing messages queued per peer before new ones are dropped.
pub const PEER_QUEUE: usize = 256;
/// How often each node retransmits what is still missing.
pub const TICK: Duration = Duration::from_millis(200);
const HANDSHAKE: Duration = Duration::from_secs(5);
const REDIAL: Duration = Duration::from_millis(500);
const PROVE_DOMAIN: &[u8] = b"agentnet/dagnet/prove/v1";
const SET_DOMAIN: &[u8] = b"agentnet/dagnet/set/v1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Wire {
    Hello { version: u32, address: Address, set: Hash, nonce: Hash },
    Prove { signature: Vec<u8> },
    Gossip { msg: GossipMessage },
}

/// Hash of the validator set, independent of the order the addresses were given in.
pub fn set_digest(set: &ValidatorSet) -> Hash {
    let mut addrs: Vec<Address> = set.members().to_vec();
    addrs.sort();
    let mut buf = SET_DOMAIN.to_vec();
    for a in addrs {
        buf.extend_from_slice(&a.0);
    }
    Hash::digest(&buf)
}

fn prove_bytes(verifier_nonce: &Hash, signer: &Address, set: &Hash) -> Vec<u8> {
    let mut out = Vec::with_capacity(PROVE_DOMAIN.len() + 96);
    out.extend_from_slice(PROVE_DOMAIN);
    out.extend_from_slice(&verifier_nonce.0);
    out.extend_from_slice(&signer.0);
    out.extend_from_slice(&set.0);
    out
}

static NONCE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// A fresh nonce. `RandomState` is seeded by the OS and the counter and clock
/// keep it unique; it is unpredictable enough to stop replay, which is all a
/// nonce is for here.
fn fresh_nonce(me: &Address) -> Hash {
    let mut buf = Vec::with_capacity(96);
    for _ in 0..4 {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u64(NONCE_COUNTER.fetch_add(1, Ordering::Relaxed));
        buf.extend_from_slice(&h.finish().to_be_bytes());
    }
    buf.extend_from_slice(&me.0);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
    buf.extend_from_slice(&nanos.to_be_bytes());
    Hash::digest(&buf)
}

async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, wire: &Wire) -> anyhow::Result<()> {
    let body = serde_json::to_vec(wire)?;
    ensure!(body.len() <= MAX_FRAME, "frame of {} bytes exceeds the limit", body.len());
    w.write_u32(body.len() as u32).await?;
    w.write_all(&body).await?;
    w.flush().await?;
    Ok(())
}

async fn read_frame<R: AsyncRead + Unpin>(r: &mut R) -> anyhow::Result<Wire> {
    let len = r.read_u32().await? as usize;
    ensure!(len <= MAX_FRAME, "frame of {len} bytes exceeds the limit");
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).await?;
    Ok(serde_json::from_slice(&buf)?)
}

/// Both sides send `Hello`, then `Prove`. Returns the authenticated peer address.
/// `expect` is the validator we dialed, if any; an accepted peer may be any member.
async fn handshake(
    stream: &mut TcpStream,
    kp: &Keypair,
    set: &ValidatorSet,
    set_hash: Hash,
    expect: Option<Address>,
) -> anyhow::Result<Address> {
    let me = kp.address();
    let my_nonce = fresh_nonce(&me);
    write_frame(
        stream,
        &Wire::Hello { version: DAG_PROTOCOL_VERSION, address: me, set: set_hash, nonce: my_nonce },
    )
    .await?;
    let (peer, peer_nonce) = match read_frame(stream).await? {
        Wire::Hello { version, address, set: theirs, nonce } => {
            ensure!(version == DAG_PROTOCOL_VERSION, "peer speaks dag protocol {version}");
            ensure!(theirs == set_hash, "peer has a different validator set");
            ensure!(set.contains(&address), "peer {address} is not a validator");
            ensure!(address != me, "peer claims our own address");
            if let Some(e) = expect {
                ensure!(e == address, "dialed validator {e} but peer says {address}");
            }
            (address, nonce)
        }
        _ => bail!("expected hello"),
    };
    write_frame(stream, &Wire::Prove { signature: kp.sign(&prove_bytes(&peer_nonce, &me, &set_hash)) })
        .await?;
    match read_frame(stream).await? {
        Wire::Prove { signature } => {
            peer.verify(&prove_bytes(&my_nonce, &peer, &set_hash), &signature)
                .map_err(|_| anyhow!("peer {peer} failed the key proof"))?;
        }
        _ => bail!("expected prove"),
    }
    Ok(peer)
}

struct Shared {
    kp: Keypair,
    set: ValidatorSet,
    set_hash: Hash,
    node: Mutex<GossipNode>,
    /// Live peers: connection id (so a stale session cannot remove a newer one) and its queue.
    peers: Mutex<HashMap<Address, (u64, mpsc::Sender<GossipMessage>)>>,
    next_conn: AtomicU64,
    dropped: AtomicU64,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl Shared {
    fn spawn(&self, fut: impl std::future::Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock().unwrap();
        tasks.retain(|h| !h.is_finished());
        tasks.push(tokio::spawn(fut));
    }

    /// Queues each envelope on its peer. A full or missing queue drops the message.
    fn dispatch(&self, envs: Vec<Envelope>) {
        let peers = self.peers.lock().unwrap();
        for Envelope { to, msg } in envs {
            match peers.get(&to) {
                Some((_, tx)) => {
                    if tx.try_send(msg).is_err() {
                        self.dropped.fetch_add(1, Ordering::Relaxed);
                    }
                }
                None => {
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
}

/// Runs one authenticated connection until either side closes it.
async fn run_session(shared: Arc<Shared>, stream: TcpStream, peer: Address) {
    let id = shared.next_conn.fetch_add(1, Ordering::Relaxed);
    let (mut rd, mut wr) = stream.into_split();
    let (tx, mut rx) = mpsc::channel::<GossipMessage>(PEER_QUEUE);
    shared.peers.lock().unwrap().insert(peer, (id, tx));
    let writer = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if write_frame(&mut wr, &Wire::Gossip { msg }).await.is_err() {
                break;
            }
        }
    });
    loop {
        match read_frame(&mut rd).await {
            Ok(Wire::Gossip { msg }) => {
                let out = shared.node.lock().unwrap().handle(peer, msg);
                shared.dispatch(out);
            }
            Ok(_) => {
                warn!(%peer, "unexpected frame after handshake; closing");
                break;
            }
            Err(e) => {
                debug!(%peer, error = %e, "dag session ended");
                break;
            }
        }
    }
    writer.abort();
    let mut peers = shared.peers.lock().unwrap();
    if matches!(peers.get(&peer), Some((c, _)) if *c == id) {
        peers.remove(&peer);
    }
}

async fn dial_forever(shared: Arc<Shared>, validator: Address, addr: SocketAddr) {
    loop {
        match TcpStream::connect(addr).await {
            Ok(mut stream) => {
                let hs = handshake(&mut stream, &shared.kp, &shared.set, shared.set_hash, Some(validator));
                match timeout(HANDSHAKE, hs).await {
                    Ok(Ok(peer)) => run_session(shared.clone(), stream, peer).await,
                    Ok(Err(e)) => warn!(%addr, error = %e, "dag handshake refused"),
                    Err(_) => warn!(%addr, "dag handshake timed out"),
                }
            }
            Err(e) => debug!(%addr, error = %e, "dag dial failed"),
        }
        sleep(REDIAL).await;
    }
}

/// A validator's DAG gossip endpoint. Dropping it stops its listener, ticks and connections.
pub struct DagNet {
    shared: Arc<Shared>,
    local_addr: SocketAddr,
}

impl DagNet {
    pub async fn bind(kp: Keypair, set: ValidatorSet, listen: SocketAddr) -> anyhow::Result<DagNet> {
        let listener = TcpListener::bind(listen).await?;
        let local_addr = listener.local_addr()?;
        let set_hash = set_digest(&set);
        let shared = Arc::new(Shared {
            node: Mutex::new(GossipNode::new(kp.clone(), set.clone())),
            kp,
            set,
            set_hash,
            peers: Mutex::new(HashMap::new()),
            next_conn: AtomicU64::new(1),
            dropped: AtomicU64::new(0),
            tasks: Mutex::new(Vec::new()),
        });

        let s = shared.clone();
        shared.spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((mut stream, addr)) => {
                        let s2 = s.clone();
                        s.spawn(async move {
                            let hs = handshake(&mut stream, &s2.kp, &s2.set, s2.set_hash, None);
                            match timeout(HANDSHAKE, hs).await {
                                Ok(Ok(peer)) => run_session(s2, stream, peer).await,
                                Ok(Err(e)) => debug!(%addr, error = %e, "dag handshake refused"),
                                Err(_) => debug!(%addr, "dag handshake timed out"),
                            }
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "dag accept failed");
                        sleep(REDIAL).await;
                    }
                }
            }
        });

        let s = shared.clone();
        shared.spawn(async move {
            let mut t = interval(TICK);
            loop {
                t.tick().await;
                let out = s.node.lock().unwrap().tick();
                s.dispatch(out);
            }
        });

        Ok(DagNet { shared, local_addr })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Dials `validator` at `addr` and keeps redialing. Only validators in the set are accepted.
    pub fn add_peer(&self, validator: Address, addr: SocketAddr) -> anyhow::Result<()> {
        ensure!(self.shared.set.contains(&validator), "{validator} is not a validator");
        ensure!(validator != self.shared.kp.address(), "cannot dial ourselves");
        let s = self.shared.clone();
        self.shared.spawn(dial_forever(s, validator, addr));
        Ok(())
    }

    /// Number of peers with an authenticated live connection.
    pub fn connected(&self) -> usize {
        self.shared.peers.lock().unwrap().len()
    }

    /// Messages dropped because a peer queue was full or the peer was not connected.
    pub fn dropped(&self) -> u64 {
        self.shared.dropped.load(Ordering::Relaxed)
    }

    /// Creates this validator's vertex for `round` and sends it to every peer.
    pub fn propose(&self, round: u64, parents: Vec<Hash>, payload: Hash) -> anyhow::Result<()> {
        let out = self.shared.node.lock().unwrap().propose(round, parents, payload)?;
        self.shared.dispatch(out);
        Ok(())
    }

    /// Read-only access to the consensus state.
    pub fn with_node<R>(&self, f: impl FnOnce(&GossipNode) -> R) -> R {
        f(&self.shared.node.lock().unwrap())
    }
}

impl Drop for DagNet {
    fn drop(&mut self) {
        for h in self.shared.tasks.lock().unwrap().drain(..) {
            h.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chain_core::dag::Vertex;
    use std::time::Instant;

    fn keys(n: usize) -> Vec<Keypair> {
        (0..n).map(|i| Keypair::insecure_from_label(&format!("net-v{i}"))).collect()
    }

    fn set_of(kps: &[Keypair]) -> ValidatorSet {
        ValidatorSet::new(kps.iter().map(|k| k.address()).collect()).unwrap()
    }

    /// Polls `cond` until it holds, or fails the test after 20 seconds.
    async fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting for: {what}");
            sleep(Duration::from_millis(20)).await;
        }
    }

    async fn loopback(n: usize) -> (Vec<DagNet>, Vec<Keypair>) {
        let kps = keys(n);
        let set = set_of(&kps);
        let mut nets = Vec::new();
        for kp in &kps {
            nets.push(DagNet::bind(kp.clone(), set.clone(), "127.0.0.1:0".parse().unwrap()).await.unwrap());
        }
        for (i, net) in nets.iter().enumerate() {
            for (j, other) in nets.iter().enumerate() {
                if i != j {
                    net.add_peer(kps[j].address(), other.local_addr()).unwrap();
                }
            }
        }
        (nets, kps)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn four_validators_over_tcp_reach_final() {
        let (nets, kps) = loopback(4).await;
        wait_for("every node connected to the other three", || {
            nets.iter().all(|n| n.connected() == 3)
        })
        .await;

        // four rounds; a validator proposes once it holds the whole previous round
        let mut prev: Vec<Hash> = Vec::new();
        for r in 0..4u64 {
            let mut now = Vec::new();
            for (i, net) in nets.iter().enumerate() {
                let parents = prev.clone();
                wait_for("previous round delivered", || {
                    parents.iter().all(|p| net.with_node(|n| n.dag().contains(p)))
                })
                .await;
                let payload = Hash::digest(format!("tx-{r}-{i}").as_bytes());
                net.propose(r, parents, payload).unwrap();
                let id = net.with_node(|n| n.dag().vertices_of(kps[i].address()).find(|v| v.round == r).unwrap().id());
                now.push(id);
            }
            prev = now;
        }

        // every node has the same ordered prefix and the same FINAL height
        wait_for("all nodes agree on order and FINAL", || {
            let lens: Vec<usize> = nets.iter().map(|n| n.with_node(|g| g.dag().ordered().len())).collect();
            let finals: Vec<u64> = nets.iter().map(|n| n.with_node(|g| g.final_height())).collect();
            lens.iter().all(|l| *l == lens[0])
                && lens[0] >= 4
                && finals.iter().all(|f| *f == finals[0] && *f > 0)
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_without_the_validator_key_is_refused() {
        let kps = keys(4);
        let set = set_of(&kps);
        let victim = DagNet::bind(kps[0].clone(), set.clone(), "127.0.0.1:0".parse().unwrap()).await.unwrap();

        // claims to be validator 1 but signs the proof with another key
        let eve = Keypair::insecure_from_label("eve");
        let mut s = TcpStream::connect(victim.local_addr()).await.unwrap();
        let set_hash = set_digest(&set);
        write_frame(&mut s, &Wire::Hello {
            version: DAG_PROTOCOL_VERSION,
            address: kps[1].address(),
            set: set_hash,
            nonce: fresh_nonce(&kps[1].address()),
        })
        .await
        .unwrap();
        let victim_nonce = match read_frame(&mut s).await.unwrap() {
            Wire::Hello { nonce, .. } => nonce,
            other => panic!("expected hello, got {other:?}"),
        };
        write_frame(&mut s, &Wire::Prove {
            signature: eve.sign(&prove_bytes(&victim_nonce, &kps[1].address(), &set_hash)),
        })
        .await
        .unwrap();
        // the victim sent its own proof before checking ours; then it must close
        assert!(matches!(read_frame(&mut s).await, Ok(Wire::Prove { .. })));
        assert!(read_frame(&mut s).await.is_err(), "victim must close the connection");
        assert_eq!(victim.connected(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_on_another_validator_set_is_refused() {
        let kps = keys(4);
        let set = set_of(&kps);
        let victim = DagNet::bind(kps[0].clone(), set, "127.0.0.1:0".parse().unwrap()).await.unwrap();
        let mut s = TcpStream::connect(victim.local_addr()).await.unwrap();
        write_frame(&mut s, &Wire::Hello {
            version: DAG_PROTOCOL_VERSION,
            address: kps[1].address(),
            set: Hash::digest(b"some other set"),
            nonce: fresh_nonce(&kps[1].address()),
        })
        .await
        .unwrap();
        let _ = read_frame(&mut s).await;
        assert!(read_frame(&mut s).await.is_err(), "a different validator set ends the connection");
        assert_eq!(victim.connected(), 0);
    }

    #[test]
    fn set_digest_ignores_member_order() {
        let kps = keys(4);
        let a = set_of(&kps);
        let mut rev: Vec<Address> = kps.iter().map(|k| k.address()).collect();
        rev.reverse();
        assert_eq!(set_digest(&a), set_digest(&ValidatorSet::new(rev).unwrap()));
    }

    #[allow(dead_code)]
    fn _uses(v: Vertex) -> Vertex {
        v
    }
}
