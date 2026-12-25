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
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{anyhow, bail, ensure, Context};
use chain_core::consensus::ValidatorSet;
use chain_core::dag::{quorum, Vertex};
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
/// How often a validator checks whether it may propose its next round.
pub const ROUND_EVERY: Duration = Duration::from_millis(500);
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

/// A fresh nonce: 32 bytes from the operating system's random source
/// (`getrandom`: BCryptGenRandom on Windows, getrandom(2) on Linux), mixed
/// with our address. A failure to read the OS source is fatal: a predictable
/// nonce would let a recorded handshake be replayed.
fn fresh_nonce(me: &Address) -> Hash {
    let mut buf = [0u8; 64];
    getrandom::fill(&mut buf[..32]).expect("the operating system random source failed");
    buf[32..].copy_from_slice(&me.0);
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
    /// The next round this validator may propose. Only [`DagNet::step`] moves it.
    next_round: Mutex<u64>,
    /// File the DAG vertices are appended to, once [`DagNet::restore_from`] set it.
    /// Held while vertices are written, so they reach the file in insertion
    /// order: a parent is always written before its children.
    log: Mutex<Option<PathBuf>>,
}

/// File, inside the data dir, where every vertex this node stores is appended.
pub const VERTEX_LOG: &str = "dag-vertices.jsonl";

/// Appends one vertex as a JSON line and syncs it to disk.
fn append_vertex(path: &Path, v: &Vertex) -> anyhow::Result<()> {
    use std::io::Write;
    let mut line = serde_json::to_vec(v)?;
    line.push(b'\n');
    let mut f = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
    f.write_all(&line)?;
    f.sync_data()?;
    Ok(())
}

/// Reads the vertices stored at `path`, oldest first. A missing file is empty.
/// A last line that does not parse is a write cut short by a crash, and is
/// ignored; a bad line anywhere else means the file is damaged, and is an error.
pub fn load_vertices(path: &Path) -> anyhow::Result<Vec<Vertex>> {
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    };
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    let mut out = Vec::with_capacity(lines.len());
    for (i, line) in lines.iter().enumerate() {
        match serde_json::from_str::<Vertex>(line) {
            Ok(v) => out.push(v),
            Err(e) if i + 1 == lines.len() => {
                warn!(path = %path.display(), error = %e, "ignoring a torn last line in the vertex log");
                break;
            }
            Err(e) => bail!("{}: line {} is not a vertex: {e}", path.display(), i + 1),
        }
    }
    Ok(out)
}

impl Shared {
    fn spawn(&self, fut: impl std::future::Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock().unwrap();
        tasks.retain(|h| !h.is_finished());
        tasks.push(tokio::spawn(fut));
    }

    /// Writes every vertex stored since the last call to the log, if there is one.
    /// The log lock is taken before the vertices are drained, so two callers
    /// cannot write out of order. Always drains, so nothing piles up without a log.
    fn persist(&self) -> anyhow::Result<()> {
        let log = self.log.lock().unwrap();
        let fresh = self.node.lock().unwrap().take_fresh();
        let Some(path) = log.as_ref() else { return Ok(()) };
        for v in &fresh {
            append_vertex(path, v)?;
        }
        Ok(())
    }

    /// Handles one gossip message, stores what it added, then sends the replies.
    fn on_message(&self, peer: Address, msg: GossipMessage) {
        let out = self.node.lock().unwrap().handle(peer, msg);
        if let Err(e) = self.persist() {
            warn!(error = %e, "could not store received dag vertices; peers will send them again");
        }
        self.dispatch(out);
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
            Ok(Wire::Gossip { msg }) => shared.on_message(peer, msg),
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

/// The next DAG round this validator may sign, kept in a file so a restart
/// never signs a round it already signed. Written with fsync and a rename,
/// so a crash leaves either the old value or the new one.
pub struct RoundStore {
    path: PathBuf,
}

impl RoundStore {
    pub fn open(dir: &Path) -> Self {
        RoundStore { path: dir.join("dag-round") }
    }

    /// The stored round, or 0 when nothing was stored yet.
    pub fn load(&self) -> anyhow::Result<u64> {
        match std::fs::read_to_string(&self.path) {
            Ok(s) => s
                .trim()
                .parse()
                .with_context(|| format!("{} does not hold a round number", self.path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(e).with_context(|| format!("reading {}", self.path.display())),
        }
    }

    pub fn save(&self, next: u64) -> anyhow::Result<()> {
        use std::io::Write;
        if let Some(dir) = self.path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let tmp = self.path.with_extension("tmp");
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(next.to_string().as_bytes())?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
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
            next_round: Mutex::new(0),
            log: Mutex::new(None),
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

    /// Loads the vertices stored in `dir` back into the DAG, then keeps storing
    /// every vertex this node adds there. Call it once, right after `bind`.
    /// Returns how many vertices were restored.
    ///
    /// Without this a cold restart of every validator stalls: each one needs a
    /// quorum of the previous round, and no validator holds any vertex of that
    /// round in memory any more.
    pub fn restore_from(&self, dir: &Path) -> anyhow::Result<usize> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join(VERTEX_LOG);
        let vertices = load_vertices(&path)?;
        let n = vertices.len();
        {
            let mut node = self.shared.node.lock().unwrap();
            for v in vertices {
                let id = v.id();
                node.restore(v).with_context(|| format!("restoring vertex {id} from {}", path.display()))?;
            }
        }
        *self.shared.log.lock().unwrap() = Some(path);
        Ok(n)
    }

    /// Creates this validator's vertex for `round` and sends it to every peer.
    /// The vertex is stored first, so a restart finds it. If storing fails, the
    /// vertex is not sent, and the error is returned.
    pub fn propose(&self, round: u64, parents: Vec<Hash>, payload: Hash) -> anyhow::Result<()> {
        let out = self.shared.node.lock().unwrap().propose(round, parents, payload)?;
        self.shared.persist()?;
        self.shared.dispatch(out);
        Ok(())
    }

    /// Sets the first round this validator may propose. Call it once, right
    /// after `bind` and before the first `step`, with the value loaded from a
    /// [`RoundStore`].
    pub fn resume_at(&self, round: u64) {
        *self.shared.next_round.lock().unwrap() = round;
    }

    /// The next round this validator may propose.
    pub fn next_round(&self) -> u64 {
        *self.shared.next_round.lock().unwrap()
    }

    /// Proposes the next round if a quorum of the previous round is already
    /// in this node's DAG. The first round has no parents.
    ///
    /// `persist` receives the round that follows and must store it durably
    /// before this returns. It runs before anything is signed, so a restart
    /// resumes at a round that was never signed: a validator never signs two
    /// different vertices for one round, which would be equivocation.
    /// Returns the round proposed, or `None` if it must wait.
    pub fn step(
        &self,
        payload: Hash,
        persist: impl FnOnce(u64) -> anyhow::Result<()>,
    ) -> anyhow::Result<Option<u64>> {
        let mut next = self.shared.next_round.lock().unwrap();
        let round = *next;
        let parents = if round == 0 {
            Vec::new()
        } else {
            let node = self.shared.node.lock().unwrap();
            let mut parents: Vec<Hash> = node
                .dag()
                .round_ids(round - 1)
                .iter()
                .filter(|id| node.dag().get(id).is_some_and(|v| self.shared.set.contains(&v.author)))
                .copied()
                .collect();
            // one vertex per author: an equivocating author must not count twice
            let mut authors = std::collections::BTreeSet::new();
            parents.retain(|id| authors.insert(node.dag().get(id).map(|v| v.author)));
            if parents.len() < quorum(self.shared.set.len()) {
                return Ok(None);
            }
            parents.sort();
            parents
        };
        persist(round + 1)?;
        self.propose(round, parents, payload)?;
        *next = round + 1;
        Ok(Some(round))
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

    /// A round needs a quorum of the previous round, is saved before it is
    /// signed, and a failed save signs nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_round_waits_for_a_quorum_and_is_saved_before_it_is_signed() {
        let (nets, _kps) = loopback(4).await;
        wait_for("every node connected", || nets.iter().all(|n| n.connected() == 3)).await;
        let payload = Hash::digest(b"tip");

        // a failed save signs nothing and keeps the round
        assert!(nets[0].step(payload, |_| Err(anyhow!("disk full"))).is_err());
        assert_eq!(nets[0].next_round(), 0);
        assert!(nets[0].with_node(|n| n.dag().round_ids(0).is_empty()));

        // round 0 is saved as 1 before it is signed
        let saved = Mutex::new(Vec::new());
        let r = nets[0]
            .step(payload, |next| {
                saved.lock().unwrap().push(next);
                Ok(())
            })
            .unwrap();
        assert_eq!(r, Some(0));
        assert_eq!(*saved.lock().unwrap(), vec![1]);
        assert_eq!(nets[0].next_round(), 1);

        // round 1 needs three of the four round-0 vertices; one is not enough
        assert_eq!(nets[0].step(payload, |_| Ok(())).unwrap(), None);

        for net in &nets[1..] {
            assert_eq!(net.step(payload, |_| Ok(())).unwrap(), Some(0));
        }
        wait_for("three round-0 vertices", || nets[0].with_node(|n| n.dag().round_ids(0).len()) >= 3).await;
        assert_eq!(nets[0].step(payload, |_| Ok(())).unwrap(), Some(1));
        assert_eq!(nets[0].next_round(), 2);
    }

    /// A long run keeps finalizing: FINAL moves on after the middle of the run,
    /// and all four agree at the end. Re-sending every certificate on every tick
    /// used to overflow the peer queues, and FINAL stopped moving.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn finality_keeps_moving_on_a_long_run_over_tcp() {
        let (nets, _kps) = loopback(4).await;
        wait_for("every node connected", || nets.iter().all(|n| n.connected() == 3)).await;
        let payload = Hash::digest(b"tip");
        let mut mid = 0;
        for i in 0..400 {
            for net in &nets {
                net.step(payload, |_| Ok(())).unwrap();
            }
            sleep(Duration::from_millis(10)).await;
            if i == 200 {
                mid = nets[0].with_node(|n| n.final_height());
            }
        }
        let finals = || -> Vec<u64> { nets.iter().map(|n| n.with_node(|g| g.final_height())).collect() };
        wait_for("all nodes agree on a FINAL past the middle of the run", || {
            let f = finals();
            f.iter().all(|x| *x == f[0]) && f[0] > mid
        })
        .await;
        let dropped: u64 = nets.iter().map(|n| n.dropped()).sum();
        eprintln!("long run: FINAL {} (at the middle {}), dropped messages {dropped}", finals()[0], mid);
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

    fn scratch_dir(name: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("agentnet-dagnet-{}-{name}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Binds one node per validator, each on its own data dir, restores it and
    /// connects the whole set.
    async fn cluster_in(dirs: &[std::path::PathBuf], kps: &[Keypair], set: &ValidatorSet) -> Vec<DagNet> {
        let mut nets = Vec::new();
        for (kp, dir) in kps.iter().zip(dirs) {
            let net = DagNet::bind(kp.clone(), set.clone(), "127.0.0.1:0".parse().unwrap()).await.unwrap();
            net.restore_from(dir).unwrap();
            net.resume_at(RoundStore::open(dir).load().unwrap());
            nets.push(net);
        }
        for (i, net) in nets.iter().enumerate() {
            for (j, other) in nets.iter().enumerate() {
                if i != j {
                    net.add_peer(kps[j].address(), other.local_addr()).unwrap();
                }
            }
        }
        wait_for("every node connected", || nets.iter().all(|n| n.connected() == 3)).await;
        nets
    }

    /// Steps every node, saving its round, until each has reached `target`.
    async fn run_until(nets: &[DagNet], dirs: &[std::path::PathBuf], target: u64) {
        let payload = Hash::digest(b"tip");
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            for (net, dir) in nets.iter().zip(dirs) {
                let store = RoundStore::open(dir);
                net.step(payload, |next| store.save(next)).unwrap();
            }
            sleep(Duration::from_millis(10)).await;
            if nets.iter().all(|n| n.next_round() >= target) {
                return;
            }
            assert!(Instant::now() < deadline, "rounds stalled before {target}");
        }
    }

    /// Every validator restarts at once, holding no vertex in memory. The DAG
    /// must come back from disk, and the cluster must keep proposing past the
    /// restart point. Without the vertex log this stalls on the first round.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cold_restart_of_every_validator_keeps_the_dag() {
        let kps = keys(4);
        let set = set_of(&kps);
        let dirs: Vec<std::path::PathBuf> = (0..4).map(|i| scratch_dir(&format!("cold-{i}"))).collect();

        let nets = cluster_in(&dirs, &kps, &set).await;
        run_until(&nets, &dirs, 6).await;
        // every node must have stored all 6 rounds x 4 authors before it stops
        wait_for("every node stored 24 vertices", || {
            dirs.iter().all(|d| load_vertices(&d.join(VERTEX_LOG)).unwrap().len() >= 24)
        })
        .await;
        drop(nets);

        let nets = cluster_in(&dirs, &kps, &set).await;
        for net in &nets {
            assert!(net.with_node(|n| n.dag().len()) >= 24, "the DAG was not restored");
        }
        run_until(&nets, &dirs, 9).await;
        assert!(nets.iter().all(|n| n.with_node(|g| g.dag().evidence().is_empty())));
        for dir in &dirs {
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn a_torn_last_line_is_ignored_but_a_bad_middle_line_is_not() {
        use std::io::Write;
        let kp = Keypair::insecure_from_label("log-test");
        let v = Vertex::sign(&kp, 0, Vec::new(), Hash::digest(b"p"));
        let dir = scratch_dir("torn");
        let path = dir.join(VERTEX_LOG);

        append_vertex(&path, &v).unwrap();
        std::fs::OpenOptions::new().append(true).open(&path).unwrap().write_all(b"{\"round\":").unwrap();
        assert_eq!(load_vertices(&path).unwrap(), vec![v.clone()]);

        // a bad line before a good one is damage, not a torn write
        std::fs::write(&path, format!("garbage\n{}\n", serde_json::to_string(&v).unwrap())).unwrap();
        assert!(load_vertices(&path).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[allow(dead_code)]
    fn _uses(v: Vertex) -> Vertex {
        v
    }
}
