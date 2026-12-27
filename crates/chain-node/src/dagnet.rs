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
use chain_core::gossip::{
    CertRecord, Envelope, Message as GossipMessage, Node as GossipNode, Snapshot,
};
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
    Hello {
        version: u32,
        address: Address,
        set: Hash,
        nonce: Hash,
    },
    Prove {
        signature: Vec<u8>,
    },
    Gossip {
        msg: GossipMessage,
    },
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
    ensure!(
        body.len() <= MAX_FRAME,
        "frame of {} bytes exceeds the limit",
        body.len()
    );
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
        &Wire::Hello {
            version: DAG_PROTOCOL_VERSION,
            address: me,
            set: set_hash,
            nonce: my_nonce,
        },
    )
    .await?;
    let (peer, peer_nonce) = match read_frame(stream).await? {
        Wire::Hello {
            version,
            address,
            set: theirs,
            nonce,
        } => {
            ensure!(
                version == DAG_PROTOCOL_VERSION,
                "peer speaks dag protocol {version}"
            );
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
    write_frame(
        stream,
        &Wire::Prove {
            signature: kp.sign(&prove_bytes(&peer_nonce, &me, &set_hash)),
        },
    )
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
    /// Messages not queued because the peer's queue was full.
    dropped_full: AtomicU64,
    /// Messages not queued because the peer had no live connection. Nothing is
    /// queued for such a peer: gossip sends again once it is back.
    dropped_offline: AtomicU64,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    /// The next round this validator may propose. Only [`DagNet::step`] moves it.
    next_round: Mutex<u64>,
    /// The data dir the logs and the snapshot live in, once [`DagNet::restore_from`] set it.
    /// Held while anything is written, so the files follow the order of the node's state.
    log: Mutex<Option<PathBuf>>,
}

/// File, inside the data dir, where every vertex this node stores is appended.
pub const VERTEX_LOG: &str = "dag-vertices.jsonl";
/// File, inside the data dir, where every certificate this node accepts is appended.
pub const CERT_LOG: &str = "dag-certs.jsonl";
/// File, inside the data dir, holding the newest FINAL snapshot.
pub const SNAPSHOT_FILE: &str = "dag-snapshot.json";
/// Checkpoint votes this validator signed, one JSON line each, stored before
/// the vote is sent, so a restart never signs another digest at their height.
pub const SIGNED_LOG: &str = "dag-signed.jsonl";

/// Appends values as JSON lines and syncs once, so a batch costs one sync.
fn append_lines<T: serde::Serialize>(path: &Path, items: &[T]) -> anyhow::Result<()> {
    use std::io::Write;
    if items.is_empty() {
        return Ok(());
    }
    let mut bytes = Vec::new();
    for item in items {
        bytes.extend(serde_json::to_vec(item)?);
        bytes.push(b'\n');
    }
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("opening {}", path.display()))?;
    let before = f.metadata()?.len();
    let written = f.write_all(&bytes).and_then(|()| f.sync_data());
    if let Err(e) = written {
        // a write cut short leaves part of a line; the next append would be
        // glued to it and turn it into a bad middle line, so cut it off now
        if let Err(cut) = f.set_len(before).and_then(|()| f.sync_data()) {
            warn!(path = %path.display(), error = %cut, "could not cut a failed append back");
        }
        return Err(e).with_context(|| format!("appending to {}", path.display()));
    }
    Ok(())
}

/// Appends one value as a JSON line and syncs it to disk.
#[cfg(test)]
fn append_line<T: serde::Serialize>(path: &Path, v: &T) -> anyhow::Result<()> {
    append_lines(path, std::slice::from_ref(v))
}

/// Writes `bytes` to `path` through a temporary file: fsync, then rename, so a
/// crash leaves the old file or the new one.
fn write_atomic(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    use std::io::Write;
    let tmp = path.with_extension("tmp");
    let mut f =
        std::fs::File::create(&tmp).with_context(|| format!("creating {}", tmp.display()))?;
    f.write_all(bytes)?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp, path).with_context(|| format!("replacing {}", path.display()))?;
    sync_dir(path)
}

/// Syncs the directory that holds `path`, so a rename into it survives a
/// power cut and not only a process crash. A no-op where directories cannot
/// be opened (Windows).
pub(crate) fn sync_dir(path: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        let dir = if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        };
        std::fs::File::open(dir)
            .and_then(|d| d.sync_all())
            .with_context(|| format!("syncing directory {}", dir.display()))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// Rewrites a JSON-lines file with exactly `items`, atomically.
fn rewrite_lines<T: serde::Serialize>(path: &Path, items: &[T]) -> anyhow::Result<()> {
    let mut bytes = Vec::new();
    for item in items {
        bytes.extend(serde_json::to_vec(item)?);
        bytes.push(b'\n');
    }
    write_atomic(path, &bytes)
}

/// Reads the JSON-lines values at `path`, oldest first, with the length in
/// bytes of the part of the file that holds them. A missing file is empty.
/// A last line that does not parse, or has no line end, is a write cut short
/// by a crash, and is left out; a bad line anywhere else means the file is
/// damaged, and is an error.
fn read_lines<T: serde::de::DeserializeOwned>(path: &Path) -> anyhow::Result<(Vec<T>, u64)> {
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), 0)),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    };
    // (start, end) of each line that is not blank; end includes its b'\n'
    let mut lines = Vec::new();
    let mut start = 0;
    while start < bytes.len() {
        let end = bytes[start..]
            .iter()
            .position(|b| *b == b'\n')
            .map_or(bytes.len(), |i| start + i + 1);
        if !bytes[start..end].iter().all(u8::is_ascii_whitespace) {
            lines.push((start, end));
        }
        start = end;
    }
    let mut out = Vec::with_capacity(lines.len());
    let mut good = 0u64;
    for (i, &(a, b)) in lines.iter().enumerate() {
        let last = i + 1 == lines.len();
        let ended = bytes[b - 1] == b'\n';
        match serde_json::from_slice::<T>(&bytes[a..b]) {
            Ok(v) if ended => {
                out.push(v);
                good = b as u64;
            }
            Ok(_) if last => {
                warn!(path = %path.display(), "ignoring a last line with no line end in the log");
            }
            Err(e) if last => {
                warn!(path = %path.display(), error = %e, "ignoring a torn last line in the log");
            }
            Ok(_) => bail!(
                "{}: line {} has no line end but is not the last",
                path.display(),
                i + 1
            ),
            Err(e) => bail!("{}: line {} does not parse: {e}", path.display(), i + 1),
        }
    }
    if out.len() == lines.len() {
        // nothing torn: keep trailing blank lines as part of the good file
        good = bytes.len() as u64;
    }
    Ok((out, good))
}

/// Reads the JSON-lines values at `path`, oldest first, as [`read_lines`] does.
fn load_lines<T: serde::de::DeserializeOwned>(path: &Path) -> anyhow::Result<Vec<T>> {
    read_lines(path).map(|(items, _)| items)
}

/// Like [`load_lines`], and also cuts a torn last line off the file, so the
/// next append starts on a fresh line instead of turning the torn line into
/// a bad middle line that stops the next restart. Used when a node restores.
fn load_and_repair<T: serde::de::DeserializeOwned>(path: &Path) -> anyhow::Result<Vec<T>> {
    let (items, good) = read_lines(path)?;
    let len = match std::fs::metadata(path) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(items),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    };
    if good < len {
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .with_context(|| format!("opening {}", path.display()))?;
        f.set_len(good)
            .and_then(|()| f.sync_all())
            .with_context(|| format!("cutting the torn last line of {}", path.display()))?;
        warn!(path = %path.display(), bytes = len - good, "cut a torn last line off the log");
    }
    Ok(items)
}

/// Reads the vertices stored at `path`, oldest first. A missing file is empty.
pub fn load_vertices(path: &Path) -> anyhow::Result<Vec<Vertex>> {
    load_lines(path)
}

/// Reads the newest snapshot at `path`, if there is one. A snapshot is written
/// atomically, so one that does not parse is damage, and is an error.
fn load_snapshot(path: &Path) -> anyhow::Result<Option<Snapshot>> {
    match std::fs::read(path) {
        Ok(bytes) => {
            Ok(Some(serde_json::from_slice(&bytes).with_context(|| {
                format!("{} is not a snapshot", path.display())
            })?))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

impl Shared {
    fn spawn(&self, fut: impl std::future::Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock().unwrap();
        tasks.retain(|h| !h.is_finished());
        tasks.push(tokio::spawn(fut));
    }

    /// Stores what the node added since the last call: appends new vertices and
    /// certificates to their logs, and when a checkpoint became FINAL, writes a
    /// snapshot, cuts the old rounds and rewrites the logs to match. Without a
    /// data dir the cut still happens, in memory. Both locks are held for the
    /// whole call, so nothing can change the node between the snapshot and the cut.
    fn persist(&self) -> anyhow::Result<()> {
        let dir = self.log.lock().unwrap();
        let mut node = self.node.lock().unwrap();
        // own checkpoint votes first: they must be on disk before any is sent
        let signed = node.take_unsaved_votes();
        if let Some(dir) = dir.as_ref() {
            if let Err(e) = append_lines(&dir.join(SIGNED_LOG), &signed) {
                node.requeue_unsaved_votes(signed);
                return Err(e.context("storing own checkpoint votes"));
            }
        }
        let fresh = node.take_fresh();
        let certs = node.take_fresh_certs();
        if let Some(dir) = dir.as_ref() {
            // a batch that could not be stored goes back to the node, so the
            // next call stores it; dropping it would leave holes in the log
            if let Err(e) = append_lines(&dir.join(VERTEX_LOG), &fresh) {
                node.requeue_fresh(fresh);
                node.requeue_fresh_certs(certs);
                return Err(e.context("storing dag vertices"));
            }
            if let Err(e) = append_lines(&dir.join(CERT_LOG), &certs) {
                node.requeue_fresh_certs(certs);
                return Err(e.context("storing dag certificates"));
            }
        }
        if let Some(snap) = node.plan_snapshot() {
            if let Some(dir) = dir.as_ref() {
                write_atomic(&dir.join(SNAPSHOT_FILE), &serde_json::to_vec(&snap)?)?;
            }
            node.apply_snapshot(&snap);
            let vertices = node.held_vertices();
            if let Some(dir) = dir.as_ref() {
                rewrite_lines(&dir.join(VERTEX_LOG), &vertices)?;
                rewrite_lines(&dir.join(CERT_LOG), &node.held_certs())?;
                rewrite_lines(&dir.join(SIGNED_LOG), &node.own_checkpoint_votes())?;
            }
            tracing::info!(
                final_height = snap.cert.height,
                floor = snap.floor,
                held = vertices.len(),
                "dag snapshot written; old rounds cut"
            );
        }
        Ok(())
    }

    /// Handles one gossip message, stores what it added, then sends the replies.
    fn on_message(&self, peer: Address, msg: GossipMessage) {
        let out = self.node.lock().unwrap().handle(peer, msg);
        if let Err(e) = self.persist() {
            warn!(error = %e, "could not store received dag vertices; they are kept and stored on a later try");
        }
        self.dispatch(self.hold_unstored_checkpoints(out));
    }

    /// Drops every checkpoint vote and certificate from `out` while an own
    /// checkpoint vote is not stored yet: a vote must be on disk before it,
    /// or a certificate holding it, leaves the node. They go out on a later
    /// tick, once storing works again.
    fn hold_unstored_checkpoints(&self, out: Vec<Envelope>) -> Vec<Envelope> {
        if !self.node.lock().unwrap().has_unsaved_votes() {
            return out;
        }
        warn!("own checkpoint vote not stored yet; holding checkpoint messages back");
        out.into_iter()
            .filter(|e| {
                !matches!(
                    e.msg,
                    GossipMessage::CheckpointVote(_) | GossipMessage::CheckpointCert(_)
                )
            })
            .collect()
    }

    /// Queues each envelope on its live peer. A message for a peer with no live
    /// connection is not queued at all; a message for a live peer whose queue is
    /// full is dropped. The two cases are counted apart.
    fn dispatch(&self, envs: Vec<Envelope>) {
        let peers = self.peers.lock().unwrap();
        for Envelope { to, msg } in envs {
            match peers.get(&to) {
                Some((_, tx)) => {
                    if tx.try_send(msg).is_err() {
                        self.dropped_full.fetch_add(1, Ordering::Relaxed);
                    }
                }
                None => {
                    self.dropped_offline.fetch_add(1, Ordering::Relaxed);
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
                let hs = handshake(
                    &mut stream,
                    &shared.kp,
                    &shared.set,
                    shared.set_hash,
                    Some(validator),
                );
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
/// never signs a round it already signed. Written with fsync, a rename and
/// an fsync of the directory, so a crash or a power cut leaves either the old
/// value or the new one, and a value `save` returned for is never lost.
pub struct RoundStore {
    path: PathBuf,
}

impl RoundStore {
    pub fn open(dir: &Path) -> Self {
        RoundStore {
            path: dir.join("dag-round"),
        }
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
        sync_dir(&self.path)
    }
}

/// A validator's DAG gossip endpoint. Dropping it stops its listener, ticks and connections.
pub struct DagNet {
    shared: Arc<Shared>,
    local_addr: SocketAddr,
}

impl DagNet {
    pub async fn bind(
        kp: Keypair,
        set: ValidatorSet,
        listen: SocketAddr,
    ) -> anyhow::Result<DagNet> {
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
            dropped_full: AtomicU64::new(0),
            dropped_offline: AtomicU64::new(0),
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
                // a tick can sign a checkpoint vote or make a certificate; both
                // are stored before they are sent
                if let Err(e) = s.persist() {
                    warn!(error = %e, "could not store dag state after a tick");
                }
                s.dispatch(s.hold_unstored_checkpoints(out));
            }
        });

        Ok(DagNet { shared, local_addr })
    }

    /// Stops every task this node started and waits until each one has ended,
    /// so nothing is written to the data dir after this returns. Dropping a
    /// [`DagNet`] only asks its tasks to stop: a task that is storing a message
    /// keeps writing until that store returns, and a node restored from the same
    /// dir in the meantime reads logs and a snapshot that are still changing.
    pub async fn shutdown(&self) {
        loop {
            // a stopping task can still start one more (the accept loop), so drain until none is left
            let handles: Vec<JoinHandle<()>> =
                self.shared.tasks.lock().unwrap().drain(..).collect();
            if handles.is_empty() {
                break;
            }
            for h in &handles {
                h.abort();
            }
            for h in handles {
                let _ = h.await;
            }
        }
        // dropping the queues ends each session's writer task
        self.shared.peers.lock().unwrap().clear();
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Dials `validator` at `addr` and keeps redialing. Only validators in the set are accepted.
    pub fn add_peer(&self, validator: Address, addr: SocketAddr) -> anyhow::Result<()> {
        ensure!(
            self.shared.set.contains(&validator),
            "{validator} is not a validator"
        );
        ensure!(
            validator != self.shared.kp.address(),
            "cannot dial ourselves"
        );
        let s = self.shared.clone();
        self.shared.spawn(dial_forever(s, validator, addr));
        Ok(())
    }

    /// Number of peers with an authenticated live connection.
    pub fn connected(&self) -> usize {
        self.shared.peers.lock().unwrap().len()
    }

    /// Messages dropped because a live peer's queue was full.
    pub fn dropped_full(&self) -> u64 {
        self.shared.dropped_full.load(Ordering::Relaxed)
    }

    /// Messages not sent because the peer had no live connection (a node that is
    /// down). These are expected while a validator is down, and are not queued.
    pub fn dropped_offline(&self) -> u64 {
        self.shared.dropped_offline.load(Ordering::Relaxed)
    }

    /// Restores this node's state from `dir` and keeps storing into it from now on.
    /// Call it once, right after `bind`. Returns how many vertices were restored.
    ///
    /// The newest snapshot comes first, so the checkpoint, the floor and the ordered
    /// tail are back. Then the vertices, then the certificates; a certificate is kept
    /// only when its vertex is held. Without this a cold restart of every validator
    /// stalls: no validator holds any vertex of the previous round in memory any
    /// more, and a restarted one would start FINAL again from 0.
    pub fn restore_from(&self, dir: &Path) -> anyhow::Result<usize> {
        std::fs::create_dir_all(dir)?;
        let mut node = self.shared.node.lock().unwrap();
        if let Some(snap) = load_snapshot(&dir.join(SNAPSHOT_FILE))? {
            let h = snap.cert.height;
            node.restore_snapshot(snap)
                .map_err(|e| anyhow!("restoring the snapshot at height {h}: {e}"))?;
        }
        // own checkpoint votes before any vertex, so nothing ordered after the
        // restart can be signed at a height this node already signed
        for vote in load_and_repair::<chain_core::finality::Vote>(&dir.join(SIGNED_LOG))? {
            node.restore_own_vote(vote);
        }
        let vertices: Vec<Vertex> = load_and_repair(&dir.join(VERTEX_LOG))?;
        let mut n = 0;
        for v in vertices {
            let id = v.id();
            if node
                .restore(v)
                .with_context(|| format!("restoring vertex {id} from {}", dir.display()))?
            {
                n += 1;
            }
        }
        for rec in load_and_repair::<CertRecord>(&dir.join(CERT_LOG))? {
            node.restore_cert(rec);
        }
        drop(node);
        *self.shared.log.lock().unwrap() = Some(dir.to_path_buf());
        Ok(n)
    }

    /// Creates this validator's vertex for `round` and sends it to every peer.
    /// The vertex is stored first, so a restart finds it. If storing fails, the
    /// vertex is not sent, and the error is returned.
    pub fn propose(&self, round: u64, parents: Vec<Hash>, payload: Hash) -> anyhow::Result<()> {
        let out = self
            .shared
            .node
            .lock()
            .unwrap()
            .propose(round, parents, payload)?;
        self.shared.persist()?;
        self.shared
            .dispatch(self.shared.hold_unstored_checkpoints(out));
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
                .filter(|id| {
                    node.dag()
                        .get(id)
                        .is_some_and(|v| self.shared.set.contains(&v.author))
                })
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
        (0..n)
            .map(|i| Keypair::insecure_from_label(&format!("net-v{i}")))
            .collect()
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
            nets.push(
                DagNet::bind(kp.clone(), set.clone(), "127.0.0.1:0".parse().unwrap())
                    .await
                    .unwrap(),
            );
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
                    parents
                        .iter()
                        .all(|p| net.with_node(|n| n.dag().contains(p)))
                })
                .await;
                let payload = Hash::digest(format!("tx-{r}-{i}").as_bytes());
                net.propose(r, parents, payload).unwrap();
                let id = net.with_node(|n| {
                    n.dag()
                        .vertices_of(kps[i].address())
                        .find(|v| v.round == r)
                        .unwrap()
                        .id()
                });
                now.push(id);
            }
            prev = now;
        }

        // every node has the same ordered prefix and the same FINAL height
        wait_for("all nodes agree on order and FINAL", || {
            let lens: Vec<usize> = nets
                .iter()
                .map(|n| n.with_node(|g| g.ordered_len()))
                .collect();
            let finals: Vec<u64> = nets
                .iter()
                .map(|n| n.with_node(|g| g.final_height()))
                .collect();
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
        wait_for("every node connected", || {
            nets.iter().all(|n| n.connected() == 3)
        })
        .await;
        let payload = Hash::digest(b"tip");

        // a failed save signs nothing and keeps the round
        assert!(nets[0]
            .step(payload, |_| Err(anyhow!("disk full")))
            .is_err());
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
        wait_for("three round-0 vertices", || {
            nets[0].with_node(|n| n.dag().round_ids(0).len()) >= 3
        })
        .await;
        assert_eq!(nets[0].step(payload, |_| Ok(())).unwrap(), Some(1));
        assert_eq!(nets[0].next_round(), 2);
    }

    /// A long run keeps finalizing: FINAL moves on after the middle of the run,
    /// and all four agree at the end. Re-sending every certificate on every tick
    /// used to overflow the peer queues, and FINAL stopped moving.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn finality_keeps_moving_on_a_long_run_over_tcp() {
        let (nets, _kps) = loopback(4).await;
        wait_for("every node connected", || {
            nets.iter().all(|n| n.connected() == 3)
        })
        .await;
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
        let finals = || -> Vec<u64> {
            nets.iter()
                .map(|n| n.with_node(|g| g.final_height()))
                .collect()
        };
        wait_for(
            "all nodes agree on a FINAL past the middle of the run",
            || {
                let f = finals();
                f.iter().all(|x| *x == f[0]) && f[0] > mid
            },
        )
        .await;
        let full: u64 = nets.iter().map(|n| n.dropped_full()).sum();
        let offline: u64 = nets.iter().map(|n| n.dropped_offline()).sum();
        eprintln!(
            "long run: FINAL {} (at the middle {}), full queues {full}, offline peers {offline}",
            finals()[0],
            mid
        );
    }

    /// A message for a peer with no live connection is counted as offline and is
    /// not queued; a message for a live peer whose queue is full is counted as full.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn messages_for_an_offline_peer_are_counted_apart_from_a_full_queue() {
        let kps = keys(4);
        let set = set_of(&kps);
        let net = DagNet::bind(kps[0].clone(), set, "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let env = |to: Address| Envelope {
            to,
            msg: GossipMessage::Request(vec![]),
        };

        net.shared.dispatch(vec![env(kps[1].address())]);
        assert_eq!((net.dropped_offline(), net.dropped_full()), (1, 0));
        assert!(
            net.shared.peers.lock().unwrap().is_empty(),
            "nothing is queued for an offline peer"
        );

        // a live peer whose queue holds its one message is full
        let (tx, _rx) = mpsc::channel::<GossipMessage>(1);
        tx.try_send(GossipMessage::Request(vec![])).unwrap();
        net.shared
            .peers
            .lock()
            .unwrap()
            .insert(kps[1].address(), (99, tx));
        net.shared.dispatch(vec![env(kps[1].address())]);
        assert_eq!((net.dropped_offline(), net.dropped_full()), (1, 1));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_without_the_validator_key_is_refused() {
        let kps = keys(4);
        let set = set_of(&kps);
        let victim = DagNet::bind(kps[0].clone(), set.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();

        // claims to be validator 1 but signs the proof with another key
        let eve = Keypair::insecure_from_label("eve");
        let mut s = TcpStream::connect(victim.local_addr()).await.unwrap();
        let set_hash = set_digest(&set);
        write_frame(
            &mut s,
            &Wire::Hello {
                version: DAG_PROTOCOL_VERSION,
                address: kps[1].address(),
                set: set_hash,
                nonce: fresh_nonce(&kps[1].address()),
            },
        )
        .await
        .unwrap();
        let victim_nonce = match read_frame(&mut s).await.unwrap() {
            Wire::Hello { nonce, .. } => nonce,
            other => panic!("expected hello, got {other:?}"),
        };
        write_frame(
            &mut s,
            &Wire::Prove {
                signature: eve.sign(&prove_bytes(&victim_nonce, &kps[1].address(), &set_hash)),
            },
        )
        .await
        .unwrap();
        // the victim sent its own proof before checking ours; then it must close
        assert!(matches!(read_frame(&mut s).await, Ok(Wire::Prove { .. })));
        assert!(
            read_frame(&mut s).await.is_err(),
            "victim must close the connection"
        );
        assert_eq!(victim.connected(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_on_another_validator_set_is_refused() {
        let kps = keys(4);
        let set = set_of(&kps);
        let victim = DagNet::bind(kps[0].clone(), set, "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let mut s = TcpStream::connect(victim.local_addr()).await.unwrap();
        write_frame(
            &mut s,
            &Wire::Hello {
                version: DAG_PROTOCOL_VERSION,
                address: kps[1].address(),
                set: Hash::digest(b"some other set"),
                nonce: fresh_nonce(&kps[1].address()),
            },
        )
        .await
        .unwrap();
        let _ = read_frame(&mut s).await;
        assert!(
            read_frame(&mut s).await.is_err(),
            "a different validator set ends the connection"
        );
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
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "agentnet-dagnet-{}-{name}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Binds one node per validator, each on its own data dir, restores it and
    /// connects the whole set.
    async fn cluster_in(
        dirs: &[std::path::PathBuf],
        kps: &[Keypair],
        set: &ValidatorSet,
    ) -> Vec<DagNet> {
        let mut nets = Vec::new();
        for (kp, dir) in kps.iter().zip(dirs) {
            let net = DagNet::bind(kp.clone(), set.clone(), "127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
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
        wait_for("every node connected", || {
            nets.iter().all(|n| n.connected() == 3)
        })
        .await;
        nets
    }

    /// Steps every node, saving its round, until each has reached `target`.
    async fn run_until(nets: &[DagNet], dirs: &[std::path::PathBuf], target: u64) {
        run_until_within(nets, dirs, target, 30).await;
    }

    /// As [`run_until`], failing after `secs` seconds. Every vertex and certificate
    /// is synced to disk, so a long run on a slow disk needs more time.
    async fn run_until_within(
        nets: &[DagNet],
        dirs: &[std::path::PathBuf],
        target: u64,
        secs: u64,
    ) {
        let payload = Hash::digest(b"tip");
        let deadline = Instant::now() + Duration::from_secs(secs);
        loop {
            for (net, dir) in nets.iter().zip(dirs) {
                let store = RoundStore::open(dir);
                net.step(payload, |next| store.save(next)).unwrap();
            }
            sleep(Duration::from_millis(10)).await;
            if nets.iter().all(|n| n.next_round() >= target) {
                return;
            }
            if Instant::now() >= deadline {
                let state: Vec<(u64, u64, usize)> = nets
                    .iter()
                    .map(|n| {
                        (
                            n.next_round(),
                            n.with_node(|g| g.dag().floor()),
                            n.with_node(|g| g.dag().len()),
                        )
                    })
                    .collect();
                panic!("rounds stalled before {target}: (next_round, floor, held) per node = {state:?}");
            }
        }
    }

    /// Every validator restarts at once, holding no vertex in memory. The DAG
    /// must come back from disk, and the cluster must keep proposing past the
    /// restart point. Without the vertex log this stalls on the first round.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cold_restart_of_every_validator_keeps_the_dag() {
        let kps = keys(4);
        let set = set_of(&kps);
        let dirs: Vec<std::path::PathBuf> =
            (0..4).map(|i| scratch_dir(&format!("cold-{i}"))).collect();

        let nets = cluster_in(&dirs, &kps, &set).await;
        run_until(&nets, &dirs, 6).await;
        // every node must have stored all 6 rounds x 4 authors before it stops
        wait_for("every node stored 24 vertices", || {
            dirs.iter()
                .all(|d| load_vertices(&d.join(VERTEX_LOG)).unwrap().len() >= 24)
        })
        .await;
        let before: Vec<u64> = nets
            .iter()
            .map(|n| n.with_node(|g| g.final_height()))
            .collect();
        for net in &nets {
            net.shutdown().await;
        }
        drop(nets);

        let nets = cluster_in(&dirs, &kps, &set).await;
        for net in &nets {
            assert!(
                net.with_node(|n| n.dag().len()) >= 24,
                "the DAG was not restored"
            );
        }
        run_until(&nets, &dirs, 9).await;
        assert!(nets
            .iter()
            .all(|n| n.with_node(|g| g.dag().evidence().is_empty())));
        // FINAL comes back from disk, it does not start again from 0
        for (net, f) in nets.iter().zip(&before) {
            assert!(
                net.with_node(|g| g.final_height()) >= *f,
                "FINAL went back after the restart"
            );
        }
        // stop the nodes first, and wait: a tick still running may write to the dir
        for net in &nets {
            net.shutdown().await;
        }
        drop(nets);
        for dir in &dirs {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// Rounds older than the kept window are cut once they are ordered, and the
    /// cluster keeps finalizing across a cold restart: a restarted validator
    /// resumes from its snapshot, and all four agree on the checkpoint digests.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn old_rounds_are_cut_and_a_restart_resumes_from_the_snapshot() {
        let kps = keys(4);
        let set = set_of(&kps);
        let dirs: Vec<std::path::PathBuf> =
            (0..4).map(|i| scratch_dir(&format!("cut-{i}"))).collect();

        let nets = cluster_in(&dirs, &kps, &set).await;
        // the first cut needs KEEP_ROUNDS + CUT_EVERY rounds, so 70 rounds is enough
        let cut_rounds = chain_core::gossip::KEEP_ROUNDS + 20;
        run_until_within(&nets, &dirs, cut_rounds, 150).await;
        wait_for("every node has a FINAL checkpoint", || {
            nets.iter().all(|n| n.with_node(|g| g.final_height()) > 0)
        })
        .await;
        for (net, dir) in nets.iter().zip(&dirs) {
            let held = net.with_node(|n| n.dag().len());
            assert!(
                net.with_node(|n| n.dag().floor()) > 0,
                "old rounds were not cut"
            );
            assert!(
                held < 4 * cut_rounds as usize,
                "{held} vertices held after cutting"
            );
            // the log holds what memory holds, and the snapshot is on disk
            assert_eq!(load_vertices(&dir.join(VERTEX_LOG)).unwrap().len(), held);
            assert!(dir.join(SNAPSHOT_FILE).exists());
            // R5: the stored own checkpoint votes were cut with the snapshot
            let snap = load_snapshot(&dir.join(SNAPSHOT_FILE)).unwrap().unwrap();
            let signed: Vec<chain_core::finality::Vote> =
                load_lines(&dir.join(SIGNED_LOG)).unwrap();
            assert!(
                signed.iter().all(|v| v.height >= snap.cert.height),
                "votes below the snapshot are still stored"
            );
        }
        let final_before = nets[0].with_node(|g| g.final_height());
        for net in &nets {
            net.shutdown().await;
        }
        drop(nets);
        // once shut down, nothing touches the data dirs, so the restart reads settled files
        let files = |d: &PathBuf| {
            [VERTEX_LOG, CERT_LOG, SNAPSHOT_FILE, SIGNED_LOG].map(|f| {
                std::fs::metadata(d.join(f))
                    .ok()
                    .map(|m| (m.len(), m.modified().ok()))
            })
        };
        let settled: Vec<_> = dirs.iter().map(files).collect();
        sleep(Duration::from_millis(500)).await;
        assert_eq!(
            dirs.iter().map(files).collect::<Vec<_>>(),
            settled,
            "a data dir changed after shutdown"
        );

        let nets = cluster_in(&dirs, &kps, &set).await;
        for net in &nets {
            assert!(
                net.with_node(|n| n.final_height()) >= final_before,
                "FINAL restarted from 0"
            );
        }
        run_until_within(&nets, &dirs, cut_rounds + 10, 150).await;
        wait_for("all nodes agree on a FINAL past the restart", || {
            let f: Vec<u64> = nets
                .iter()
                .map(|n| n.with_node(|g| g.final_height()))
                .collect();
            f.iter().all(|x| *x == f[0]) && f[0] > final_before
        })
        .await;
        let digests: Vec<Hash> = nets
            .iter()
            .map(|n| n.with_node(|g| g.final_digest().unwrap()))
            .collect();
        assert!(
            digests.iter().all(|d| *d == digests[0]),
            "nodes disagree on the checkpoint digest"
        );
        for net in &nets {
            net.shutdown().await;
        }
        drop(nets);
        for dir in &dirs {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    #[test]
    fn a_torn_last_line_is_ignored_but_a_bad_middle_line_is_not() {
        use std::io::Write;
        let kp = Keypair::insecure_from_label("log-test");
        let v = Vertex::sign(&kp, 0, Vec::new(), Hash::digest(b"p"));
        let dir = scratch_dir("torn");
        let path = dir.join(VERTEX_LOG);

        append_line(&path, &v).unwrap();
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"{\"round\":")
            .unwrap();
        assert_eq!(load_vertices(&path).unwrap(), vec![v.clone()]);

        // a bad line before a good one is damage, not a torn write
        std::fs::write(
            &path,
            format!("garbage\n{}\n", serde_json::to_string(&v).unwrap()),
        )
        .unwrap();
        assert!(load_vertices(&path).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A torn last line is cut off when the node restores, so the appends
    /// after the restart start on a fresh line and the next restart still
    /// reads the whole log.
    #[test]
    fn a_torn_last_line_is_cut_on_restore_and_later_appends_still_load() {
        use std::io::Write;
        let kp = Keypair::insecure_from_label("repair-test");
        let v0 = Vertex::sign(&kp, 0, Vec::new(), Hash::digest(b"p0"));
        let v1 = Vertex::sign(&kp, 1, Vec::new(), Hash::digest(b"p1"));
        let dir = scratch_dir("repair");
        let path = dir.join(VERTEX_LOG);
        let whole = serde_json::to_string(&v1).unwrap();
        let torn: [&[u8]; 3] = [
            b"{\"round\":",   // cut mid-line
            b"\0\0\0\0\n",    // zero-filled after a power cut
            whole.as_bytes(), // whole value, no line end
        ];
        for tail in torn {
            let _ = std::fs::remove_file(&path);
            append_line(&path, &v0).unwrap();
            let good = std::fs::metadata(&path).unwrap().len();
            std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap()
                .write_all(tail)
                .unwrap();
            assert_eq!(load_and_repair::<Vertex>(&path).unwrap(), vec![v0.clone()]);
            assert_eq!(
                std::fs::metadata(&path).unwrap().len(),
                good,
                "torn tail cut"
            );
            // the next append after the restart, and the restart after it
            append_line(&path, &v1).unwrap();
            assert_eq!(
                load_vertices(&path).unwrap(),
                vec![v0.clone(), v1.clone()],
                "the log reads whole after an append"
            );
        }
        // a whole log is left as it is
        let len = std::fs::metadata(&path).unwrap().len();
        load_and_repair::<Vertex>(&path).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), len);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A batch that could not be stored is kept and stored by the next call,
    /// instead of being dropped and leaving a hole in the log.
    #[tokio::test]
    async fn a_failed_store_keeps_the_batch_for_the_next_try() {
        let kp = Keypair::insecure_from_label("store-fail");
        let set = ValidatorSet::new(vec![kp.address()]).unwrap();
        let dir = scratch_dir("store-fail");
        let net = DagNet::bind(kp.clone(), set, "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        net.restore_from(&dir).unwrap();
        // a directory where the vertex log belongs makes every append fail
        std::fs::create_dir(dir.join(VERTEX_LOG)).unwrap();
        assert!(net.step(Hash::digest(b"a"), |_| Ok(())).is_err());
        assert_eq!(net.with_node(|n| n.dag().len()), 1, "signed and held");
        std::fs::remove_dir(dir.join(VERTEX_LOG)).unwrap();
        net.shared.persist().unwrap();
        assert_eq!(
            load_vertices(&dir.join(VERTEX_LOG)).unwrap().len(),
            1,
            "the vertex of the failed store is stored by the next try"
        );
        net.shutdown().await;
        drop(net);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[allow(dead_code)]
    fn _uses(v: Vertex) -> Vertex {
        v
    }

    /// R4: a validator that stops right after storing round `r + 1`, before
    /// or after signing round `r`, never signs a second vertex at round `r`
    /// once it is started again from the same directory.
    #[tokio::test]
    async fn a_restart_after_saving_the_round_never_signs_that_round_again() {
        let kp = Keypair::insecure_from_label("restart-v0");
        let set = ValidatorSet::new(vec![kp.address()]).unwrap();
        let dir = scratch_dir("r4-restart");
        let start = || async {
            let net = DagNet::bind(kp.clone(), set.clone(), "127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            net.restore_from(&dir).unwrap();
            net.resume_at(RoundStore::open(&dir).load().unwrap());
            net
        };
        let mine_at = |net: &DagNet, round: u64| {
            net.with_node(|n| {
                n.dag()
                    .round_ids(round)
                    .iter()
                    .filter(|id| n.dag().get(id).is_some_and(|v| v.author == kp.address()))
                    .count()
            })
        };
        let store = RoundStore::open(&dir);

        // rounds 0..3 go normally, then the process stops
        let net = start().await;
        for _ in 0..3 {
            net.step(Hash::digest(b"a"), |next| store.save(next))
                .unwrap();
        }
        assert_eq!(net.next_round(), 3);
        net.shutdown().await;
        drop(net);

        // restart: round 2 comes back from the log, the counter from its file
        let net = start().await;
        assert_eq!(net.next_round(), 3, "resumes at the stored round");
        assert_eq!(mine_at(&net, 2), 1, "round 2 restored");
        net.step(Hash::digest(b"b"), |next| store.save(next))
            .unwrap();
        assert_eq!(mine_at(&net, 3), 1);

        // crash: round 5 is stored, then the process dies before signing 4
        let err = net.step(Hash::digest(b"a"), |next| {
            store.save(next)?;
            anyhow::bail!("killed after saving round {next}")
        });
        assert!(err.is_err());
        assert_eq!(mine_at(&net, 4), 0, "nothing signed at round 4");
        net.shutdown().await;
        drop(net);

        // restart: the node is past round 4 and never signs it, whatever the payload
        let net = start().await;
        assert_eq!(net.next_round(), 5, "resumes past the stored round");
        let stepped = net
            .step(Hash::digest(b"other"), |next| store.save(next))
            .unwrap();
        assert_eq!(stepped, None, "round 5 waits for a round-4 quorum");
        assert_eq!(
            mine_at(&net, 4),
            0,
            "round 4 is never signed after the restart"
        );
        for r in 0..=5 {
            assert!(mine_at(&net, r) <= 1, "two own vertices at round {r}");
        }
        net.shutdown().await;
        drop(net);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// R5: every own checkpoint vote is on disk, and a restarted validator
    /// gets them back before it orders anything, so it cannot sign a second
    /// digest at a height it signed before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn own_checkpoint_votes_are_stored_and_restored() {
        let kps = keys(4);
        let set = set_of(&kps);
        let dirs: Vec<std::path::PathBuf> = (0..4)
            .map(|i| scratch_dir(&format!("signed-{i}")))
            .collect();
        let nets = cluster_in(&dirs, &kps, &set).await;
        // every vertex and checkpoint vote is synced to disk: alone this takes
        // about 12 s, beside the rest of the suite about 28 s, so 30 s is too tight
        run_until_within(&nets, &dirs, 16, 120).await;
        wait_for("every node has a FINAL checkpoint", || {
            nets.iter().all(|n| n.with_node(|g| g.final_height()) > 0)
        })
        .await;
        let mut stored = Vec::new();
        for ((net, dir), kp) in nets.iter().zip(&dirs).zip(&kps) {
            let votes: Vec<chain_core::finality::Vote> = load_lines(&dir.join(SIGNED_LOG)).unwrap();
            assert!(!votes.is_empty(), "no own vote stored");
            assert!(votes.iter().all(|v| v.signer == kp.address()));
            // everything signed in memory is on disk
            let held = net.with_node(|n| n.own_checkpoint_votes());
            for v in &held {
                assert!(
                    votes.contains(v),
                    "vote at {} signed but not stored",
                    v.height
                );
            }
            assert!(!net.with_node(|n| n.has_unsaved_votes()));
            stored.push(votes);
        }
        for net in &nets {
            net.shutdown().await;
        }
        drop(nets);

        // restart all four from their directories
        let nets = cluster_in(&dirs, &kps, &set).await;
        for (net, votes) in nets.iter().zip(&stored) {
            let back = net.with_node(|n| n.own_checkpoint_votes());
            for v in votes {
                assert!(back.contains(v), "vote at {} not restored", v.height);
            }
        }
        run_until_within(&nets, &dirs, 24, 120).await;
        for net in &nets {
            assert_eq!(net.with_node(|n| n.checkpoint_conflicts()), 0);
        }
        for net in &nets {
            net.shutdown().await;
        }
        drop(nets);
        for dir in &dirs {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}
