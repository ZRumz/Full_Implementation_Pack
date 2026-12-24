use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chain_core::{
    Address, Block, Chain, ChainError, ChainMetrics, GenesisConfig, Hash, Keypair, Transaction,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tracing::{debug, info, warn};

use crate::protocol::{
    read_message, write_message, Message, NodeInfo, MAX_BLOCKS_PER_REPLY, PROTOCOL_VERSION,
};
use crate::store::BlockStore;

/// Blocks stamped further than this into the future are dropped.
pub const MAX_CLOCK_DRIFT_MS: u64 = 5_000;
/// A peer must say `Hello` (or ask for metrics) within this time.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Outgoing messages buffered per peer; a peer that falls this far behind
/// misses gossip and catches up through `GetBlocks` later.
const PEER_QUEUE: usize = 1024;
/// Remembered transaction ids and block hashes, to stop gossip loops.
const SEEN_CAPACITY: usize = 50_000;

pub struct NodeConfig {
    pub listen: SocketAddr,
    /// Peers to dial and keep reconnecting to.
    pub peers: Vec<SocketAddr>,
    /// Peers given as `host:port`, such as a Docker service name. The name
    /// is resolved again on every dial, so a peer that restarts with a new
    /// address is found again.
    pub peer_hosts: Vec<String>,
    pub genesis: GenesisConfig,
    /// Signing key when this node is a validator.
    pub validator: Option<Keypair>,
    /// Slot length: a validator produces a block only once at least this
    /// long has passed since the timestamp of the block it builds on.
    pub slot: Duration,
    pub max_peers: usize,
    /// Directory to keep blocks in across restarts. `None` keeps them in
    /// memory only.
    pub data_dir: Option<PathBuf>,
}

impl NodeConfig {
    pub fn new(listen: SocketAddr, genesis: GenesisConfig) -> Self {
        NodeConfig {
            listen,
            peers: vec![],
            peer_hosts: vec![],
            genesis,
            validator: None,
            slot: Duration::from_millis(1_000),
            max_peers: 32,
            data_dir: None,
        }
    }
}

/// A running node. Dropping it stops all of its tasks and connections.
pub struct Node {
    shared: Arc<Shared>,
    local_addr: SocketAddr,
}

struct Peer {
    addr: SocketAddr,
    tx: mpsc::Sender<Message>,
}

struct Shared {
    chain: Mutex<Chain>,
    genesis: Hash,
    peers: Mutex<HashMap<u64, Peer>>,
    seen: Mutex<Seen>,
    next_peer_id: AtomicU64,
    /// Highest height any peer has claimed. A validator that is behind it
    /// waits to sync instead of producing a block on a stale tip.
    best_peer_height: AtomicU64,
    max_peers: usize,
    validator: Option<Address>,
    slot: Duration,
    started_ms: u64,
    store: Option<BlockStore>,
    /// Whether this node was given peers to dial. Such a validator waits to
    /// hear from one before producing, so that after a restart it does not
    /// build on a stale tip.
    expects_peers: bool,
    tasks: Mutex<JoinSet<()>>,
}

impl Node {
    pub async fn start(cfg: NodeConfig) -> anyhow::Result<Node> {
        let mut chain = Chain::new(cfg.genesis)?;
        let genesis = chain.block(0).expect("genesis").hash();
        let store = match &cfg.data_dir {
            Some(dir) => {
                let store = BlockStore::open(dir, genesis)?;
                let loaded = store.load_into(&mut chain)?;
                info!(dir = %dir.display(), loaded, height = chain.height(), "loaded stored blocks");
                Some(store)
            }
            None => None,
        };
        let listener = TcpListener::bind(cfg.listen).await?;
        let local_addr = listener.local_addr()?;
        let shared = Arc::new(Shared {
            chain: Mutex::new(chain),
            genesis,
            peers: Mutex::new(HashMap::new()),
            seen: Mutex::new(Seen::default()),
            next_peer_id: AtomicU64::new(1),
            best_peer_height: AtomicU64::new(0),
            max_peers: cfg.max_peers,
            validator: cfg.validator.as_ref().map(Keypair::address),
            slot: cfg.slot,
            started_ms: now_ms(),
            store,
            expects_peers: !cfg.peers.is_empty() || !cfg.peer_hosts.is_empty(),
            tasks: Mutex::new(JoinSet::new()),
        });
        info!(%local_addr, genesis = %genesis, "node listening");

        let s = shared.clone();
        shared.spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, addr)) => {
                        let s2 = s.clone();
                        s.spawn(async move { s2.run_connection(stream, addr).await });
                    }
                    Err(e) => warn!(error = %e, "accept failed"),
                }
            }
        });
        for addr in cfg.peers {
            shared.clone().dial_forever(addr.to_string());
        }
        for host in cfg.peer_hosts {
            shared.clone().dial_forever(host);
        }
        if let Some(kp) = cfg.validator {
            let s = shared.clone();
            let slot = cfg.slot;
            shared.spawn(async move { s.produce_loop(kp, slot).await });
        }
        Ok(Node { shared, local_addr })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Dial `addr` and keep the connection up, reconnecting with backoff.
    pub fn connect(&self, addr: SocketAddr) {
        self.shared.clone().dial_forever(addr.to_string());
    }

    pub fn peer_count(&self) -> usize {
        self.shared.peers.lock().unwrap().len()
    }

    pub fn height(&self) -> u64 {
        self.shared.chain().height()
    }

    pub fn metrics(&self) -> ChainMetrics {
        self.shared.chain().metrics()
    }

    /// What this node answers to `GetNodeInfo`.
    pub fn info(&self) -> NodeInfo {
        self.shared.info()
    }

    /// Read-only access to the chain, e.g. for balances in tests.
    pub fn with_chain<R>(&self, f: impl FnOnce(&Chain) -> R) -> R {
        f(&self.shared.chain())
    }

    /// Add a transaction to the local mempool and gossip it.
    pub fn submit_transaction(&self, tx: Transaction) -> Result<Hash, ChainError> {
        let id = self.shared.chain().submit_transaction(tx.clone())?;
        self.shared.seen().insert(id);
        self.shared.broadcast(Message::Tx { tx }, None);
        Ok(id)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.shared.tasks.lock().unwrap().abort_all();
    }
}

impl Shared {
    fn chain(&self) -> MutexGuard<'_, Chain> {
        self.chain.lock().unwrap()
    }

    fn seen(&self) -> MutexGuard<'_, Seen> {
        self.seen.lock().unwrap()
    }

    fn spawn(&self, fut: impl std::future::Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock().unwrap();
        while tasks.try_join_next().is_some() {}
        tasks.spawn(fut);
    }

    fn info(&self) -> NodeInfo {
        let mut peers: Vec<String> = self
            .peers
            .lock()
            .unwrap()
            .values()
            .map(|p| p.addr.to_string())
            .collect();
        peers.sort();
        NodeInfo {
            protocol_version: PROTOCOL_VERSION,
            genesis: self.genesis,
            validator: self.validator,
            peers,
            best_peer_height: self.best_peer_height.load(Ordering::Relaxed),
            slot_ms: self.slot.as_millis() as u64,
            started_ms: self.started_ms,
        }
    }

    /// Up to `limit` blocks from height `from`, capped per reply.
    fn blocks_from(&self, from: u64, limit: u32) -> Vec<Block> {
        let limit = limit.min(MAX_BLOCKS_PER_REPLY) as u64;
        let chain = self.chain();
        (from..from.saturating_add(limit))
            .map_while(|h| chain.block(h).cloned())
            .collect()
    }

    /// Dial `target` (`ip:port` or `host:port`) and keep the connection up.
    /// A host name is resolved again on every attempt.
    fn dial_forever(self: Arc<Self>, target: String) {
        let s = self.clone();
        self.spawn(async move {
            let mut backoff = Duration::from_millis(200);
            loop {
                match TcpStream::connect(target.as_str()).await {
                    Ok(stream) => {
                        backoff = Duration::from_millis(200);
                        match stream.peer_addr() {
                            Ok(addr) => s.clone().run_connection(stream, addr).await,
                            Err(e) => debug!(%target, error = %e, "no peer address"),
                        }
                    }
                    Err(e) => debug!(%target, error = %e, "dial failed"),
                }
                sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(5));
            }
        });
    }

    async fn run_connection(self: Arc<Self>, stream: TcpStream, addr: SocketAddr) {
        let _ = stream.set_nodelay(true);
        let (mut rd, mut wr) = stream.into_split();
        let (tx, mut rx) = mpsc::channel::<Message>(PEER_QUEUE);
        self.spawn(async move {
            while let Some(msg) = rx.recv().await {
                if let Err(e) = write_message(&mut wr, &msg).await {
                    debug!(%addr, error = %e, "write failed");
                    break;
                }
            }
        });
        let hello = Message::Hello {
            version: PROTOCOL_VERSION,
            genesis: self.genesis,
            height: self.chain().height(),
        };
        if tx.try_send(hello).is_err() {
            return;
        }

        let mut peer_id: Option<u64> = None;
        loop {
            let read = if peer_id.is_some() {
                read_message(&mut rd).await
            } else {
                match timeout(HANDSHAKE_TIMEOUT, read_message(&mut rd)).await {
                    Ok(r) => r,
                    Err(_) => {
                        debug!(%addr, "handshake timed out");
                        break;
                    }
                }
            };
            let msg = match read {
                Ok(m) => m,
                Err(e) => {
                    debug!(%addr, error = %e, "connection closed");
                    break;
                }
            };
            let keep = match (peer_id, msg) {
                // Read-only requests are answered with or without a
                // handshake, so monitoring tools need not join as peers.
                (_, Message::GetMetrics) => {
                    let metrics = self.chain().metrics();
                    tx.try_send(Message::Metrics { metrics }).is_ok()
                }
                (_, Message::GetNodeInfo) => {
                    tx.try_send(Message::NodeInfo { info: self.info() }).is_ok()
                }
                (None, Message::GetBlocks { from, limit }) => {
                    let blocks = self.blocks_from(from, limit);
                    tx.try_send(Message::Blocks { blocks }).is_ok()
                }
                (
                    None,
                    Message::Hello {
                        version,
                        genesis,
                        height,
                    },
                ) => match self.on_hello(addr, version, genesis, height, &tx) {
                    Some(id) => {
                        peer_id = Some(id);
                        true
                    }
                    None => false,
                },
                (None, other) => {
                    debug!(%addr, msg = ?std::mem::discriminant(&other), "message before hello");
                    false
                }
                (Some(_), Message::Hello { .. }) => false,
                (Some(id), msg) => {
                    self.on_message(id, msg, &tx);
                    true
                }
            };
            if !keep {
                break;
            }
        }
        if let Some(id) = peer_id {
            self.peers.lock().unwrap().remove(&id);
            info!(%addr, "peer disconnected");
        }
    }

    fn on_hello(
        &self,
        addr: SocketAddr,
        version: u32,
        genesis: Hash,
        height: u64,
        tx: &mpsc::Sender<Message>,
    ) -> Option<u64> {
        if version != PROTOCOL_VERSION {
            warn!(%addr, version, "protocol version mismatch");
            return None;
        }
        if genesis != self.genesis {
            warn!(%addr, theirs = %genesis, "different genesis; dropping peer");
            return None;
        }
        let id = {
            let mut peers = self.peers.lock().unwrap();
            if peers.len() >= self.max_peers {
                debug!(%addr, "peer limit reached");
                return None;
            }
            let id = self.next_peer_id.fetch_add(1, Ordering::Relaxed);
            peers.insert(
                id,
                Peer {
                    addr,
                    tx: tx.clone(),
                },
            );
            id
        };
        info!(%addr, height, "peer connected");
        self.note_peer_height(height);
        let ours = self.chain().height();
        if height > ours {
            let _ = tx.try_send(Message::GetBlocks {
                from: ours + 1,
                limit: MAX_BLOCKS_PER_REPLY,
            });
        }
        Some(id)
    }

    fn on_message(&self, from: u64, msg: Message, reply: &mpsc::Sender<Message>) {
        match msg {
            Message::Tx { tx } => self.on_tx(from, tx),
            Message::Block { block } => self.on_block(from, block, reply),
            Message::GetBlocks { from: start, limit } => {
                let blocks = self.blocks_from(start, limit);
                let _ = reply.try_send(Message::Blocks { blocks });
            }
            Message::Blocks { blocks } => self.on_blocks(blocks, reply),
            Message::Metrics { .. }
            | Message::Hello { .. }
            | Message::GetMetrics
            | Message::GetNodeInfo
            | Message::NodeInfo { .. } => {}
        }
    }

    fn on_tx(&self, from: u64, tx: Transaction) {
        let id = tx.id();
        if !self.seen().insert(id) {
            return;
        }
        match self.chain().submit_transaction(tx.clone()) {
            Ok(_) => self.broadcast(Message::Tx { tx }, Some(from)),
            Err(e) => debug!(error = %e, "rejected gossiped transaction"),
        }
    }

    fn on_block(&self, from: u64, block: Block, reply: &mpsc::Sender<Message>) {
        let hash = block.hash();
        if !self.seen().insert(hash) {
            return;
        }
        if block.header.timestamp_ms > now_ms() + MAX_CLOCK_DRIFT_MS {
            warn!(
                height = block.header.height,
                "block timestamp too far in the future"
            );
            return;
        }
        let h = block.header.height;
        self.note_peer_height(h);
        let mut chain = self.chain();
        let ours = chain.height();
        if h < ours {
            return;
        }
        if h == ours {
            // A competitor for our tip: take it if the fork-choice rule picks
            // it, so every node settles on the same block for this height.
            if chain.prefers_over_tip(&block) {
                match chain.replace_tip(block.clone()) {
                    Ok(old) => {
                        self.persist(&block);
                        drop(chain);
                        info!(height = h, replaced = %old.hash(), "switched to a competing block");
                        self.broadcast(Message::Block { block }, Some(from));
                    }
                    Err(e) => warn!(height = h, error = %e, "rejected competing block"),
                }
            }
            return;
        }
        if h > ours + 1 {
            // We are behind: forget the block so it can be taken again
            // once the gap is filled, and ask this peer for the gap.
            drop(chain);
            self.seen().remove(&hash);
            let _ = reply.try_send(Message::GetBlocks {
                from: ours + 1,
                limit: MAX_BLOCKS_PER_REPLY,
            });
            return;
        }
        match chain.import_block(block.clone()) {
            Ok(()) => {
                self.persist(&block);
                drop(chain);
                debug!(height = h, "imported gossiped block");
                self.broadcast(Message::Block { block }, Some(from));
            }
            Err(ChainError::BadParent) => {
                // The peer built on another block for our tip's height. Ask
                // for it from that height, so the fork-choice rule can
                // compare the two.
                drop(chain);
                self.seen().remove(&hash);
                let _ = reply.try_send(Message::GetBlocks {
                    from: ours,
                    limit: MAX_BLOCKS_PER_REPLY,
                });
            }
            Err(e) => warn!(height = h, error = %e, "rejected gossiped block"),
        }
    }

    fn on_blocks(&self, blocks: Vec<Block>, reply: &mpsc::Sender<Message>) {
        let full_batch = blocks.len() as u32 >= MAX_BLOCKS_PER_REPLY;
        let mut chain = self.chain();
        let mut all_ok = true;
        for block in blocks {
            let h = block.header.height;
            if h < chain.height() {
                continue;
            }
            let hash = block.hash();
            if h == chain.height() {
                if chain.prefers_over_tip(&block) && chain.replace_tip(block.clone()).is_ok() {
                    info!(height = h, "sync: switched to a competing block");
                    self.persist(&block);
                    self.seen().insert(hash);
                }
                continue;
            }
            if let Err(e) = chain.import_block(block.clone()) {
                if e == ChainError::BadParent && h == chain.height() + 1 {
                    // The peer's chain has another block at our tip's
                    // height. Fetch from that height so the fork-choice rule
                    // can compare the two.
                    let from = chain.height();
                    drop(chain);
                    debug!(
                        height = h,
                        "sync: our tip differs from the peer's; fetching theirs"
                    );
                    let _ = reply.try_send(Message::GetBlocks {
                        from,
                        limit: MAX_BLOCKS_PER_REPLY,
                    });
                    return;
                }
                warn!(height = h, error = %e, "sync: rejected block");
                all_ok = false;
                break;
            }
            self.persist(&block);
            self.seen().insert(hash);
        }
        let height = chain.height();
        drop(chain);
        if full_batch && all_ok {
            let _ = reply.try_send(Message::GetBlocks {
                from: height + 1,
                limit: MAX_BLOCKS_PER_REPLY,
            });
        }
    }

    fn persist(&self, block: &Block) {
        if let Some(store) = &self.store {
            if let Err(e) = store.save(block) {
                warn!(height = block.header.height, error = %e, "could not store block");
            }
        }
    }

    fn note_peer_height(&self, h: u64) {
        self.best_peer_height.fetch_max(h, Ordering::Relaxed);
    }

    fn broadcast(&self, msg: Message, except: Option<u64>) {
        let peers = self.peers.lock().unwrap();
        for (id, peer) in peers.iter() {
            if Some(*id) == except {
                continue;
            }
            if let Err(mpsc::error::TrySendError::Full(_)) = peer.tx.try_send(msg.clone()) {
                warn!(addr = %peer.addr, "peer queue full; dropping message");
            }
        }
    }

    /// Produce a block whenever this validator holds the next slot and a
    /// full slot has passed since the tip's timestamp. Checking only "is it
    /// my turn" on a timer of its own let validators whose timers run out of
    /// phase produce several blocks per slot, most visibly right after a
    /// stall; anchoring on the tip's timestamp keeps blocks a slot apart.
    async fn produce_loop(self: Arc<Self>, kp: Keypair, slot: Duration) {
        let me = kp.address();
        let slot_ms = slot.as_millis() as u64;
        // Check several times per slot so a block lands close to its time.
        let mut tick = tokio::time::interval((slot / 4).max(Duration::from_millis(5)));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let block = {
                let mut chain = self.chain();
                let now = now_ms();
                let wait_ms = slot_ms.max(chain.min_block_interval_ms());
                if now < chain.tip().header.timestamp_ms.saturating_add(wait_ms) {
                    continue;
                }
                // The turn moves on to the next validator when the scheduled
                // one stays silent past the genesis proposer timeout.
                if chain.proposer_at(now) != me {
                    continue;
                }
                if chain.height() < self.best_peer_height.load(Ordering::Relaxed) {
                    debug!("behind peers; syncing before producing");
                    continue;
                }
                // Just started and no peer has said hello yet: wait a while
                // to learn the network's height before producing on our own.
                if self.expects_peers
                    && self.peers.lock().unwrap().is_empty()
                    && now < self.started_ms.saturating_add(10 * slot_ms)
                {
                    continue;
                }
                let ts = now;
                let block = chain.produce_block(&kp, ts);
                if let Ok(b) = &block {
                    self.persist(b);
                }
                block
            };
            match block {
                Ok(block) => {
                    info!(
                        height = block.header.height,
                        txs = block.txs.len(),
                        "produced block"
                    );
                    self.seen().insert(block.hash());
                    self.broadcast(Message::Block { block }, None);
                }
                Err(e) => warn!(error = %e, "block production failed"),
            }
        }
    }
}

/// Bounded set of recently seen ids; the oldest are forgotten first.
#[derive(Default)]
struct Seen {
    set: HashSet<Hash>,
    order: VecDeque<Hash>,
}

impl Seen {
    /// Returns `true` if `h` was not seen before.
    fn insert(&mut self, h: Hash) -> bool {
        if !self.set.insert(h) {
            return false;
        }
        self.order.push_back(h);
        if self.order.len() > SEEN_CAPACITY {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
        true
    }

    fn remove(&mut self, h: &Hash) {
        if self.set.remove(h) {
            self.order.retain(|x| x != h);
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
