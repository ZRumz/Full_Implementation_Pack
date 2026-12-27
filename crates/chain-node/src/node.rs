use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chain_core::{
    Address, Block, Chain, ChainError, ChainMetrics, GenesisConfig, GovVote, Hash, ImportOutcome,
    Keypair, Transaction,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tracing::{debug, info, warn};

use crate::agent::{AgentConfig, AgentGate, Approval, AuditEntry};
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
/// Remembered transaction ids, vote ids and block hashes, to stop gossip
/// loops.
const SEEN_CAPACITY: usize = 50_000;
/// When a block's parent is unknown, ask for this many blocks below our
/// height as well, so a short fork can be fetched in one round trip.
const SYNC_OVERLAP: u64 = 16;

pub struct NodeConfig {
    pub listen: SocketAddr,
    /// Peers to dial and keep reconnecting to.
    pub peers: Vec<SocketAddr>,
    /// Peers given as `host:port`, such as a Docker service name. The name
    /// is resolved again on every dial, so a peer that restarts with a new
    /// address is found again.
    pub peer_hosts: Vec<String>,
    pub genesis: GenesisConfig,
    /// Signing key when this node is a validator. It produces a block in
    /// each slot it owns; the slot length comes from the genesis config.
    pub validator: Option<Keypair>,
    pub max_peers: usize,
    /// Directory to keep blocks in across restarts. `None` keeps them in
    /// memory only.
    pub data_dir: Option<PathBuf>,
    /// Take agent proposals and sign votes for them with `validator`.
    /// `None` refuses every proposal.
    pub agent: Option<AgentConfig>,
}

impl NodeConfig {
    pub fn new(listen: SocketAddr, genesis: GenesisConfig) -> Self {
        NodeConfig {
            listen,
            peers: vec![],
            peer_hosts: vec![],
            genesis,
            validator: None,
            max_peers: 32,
            data_dir: None,
            agent: None,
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
    /// Highest height any peer has claimed, reported in `NodeInfo`.
    best_peer_height: AtomicU64,
    max_peers: usize,
    validator: Option<Address>,
    slot_ms: u64,
    started_ms: u64,
    store: Option<BlockStore>,
    /// Whether this node was given peers to dial. Such a validator waits to
    /// hear from one before producing, so that after a restart it does not
    /// build on a stale tip.
    expects_peers: bool,
    agent: Option<AgentGate>,
    tasks: Mutex<JoinSet<()>>,
}

impl Node {
    pub async fn start(cfg: NodeConfig) -> anyhow::Result<Node> {
        let mut chain = Chain::new(cfg.genesis)?;
        let genesis = chain.genesis_hash();
        let slot_ms = chain.slot_ms();
        let store = match &cfg.data_dir {
            Some(dir) => {
                let store = BlockStore::open(dir, genesis)?;
                let loaded = store.load_into(&mut chain)?;
                info!(dir = %dir.display(), loaded, height = chain.height(), "loaded stored blocks");
                Some(store)
            }
            None => None,
        };
        let agent = match (cfg.agent, &cfg.validator) {
            (Some(a), Some(kp)) => Some(AgentGate::new(a, kp.clone())?),
            (Some(_), None) => anyhow::bail!("agent proposals need a validator key to sign with"),
            (None, _) => None,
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
            slot_ms,
            started_ms: now_ms(),
            store,
            expects_peers: !cfg.peers.is_empty() || !cfg.peer_hosts.is_empty(),
            agent,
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
            shared.spawn(async move { s.produce_loop(kp, slot_ms).await });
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
        self.shared.accept_tx(tx, None)
    }

    /// Add a governance vote to the local pool and gossip it.
    pub fn submit_vote(&self, vote: GovVote) -> Result<Hash, ChainError> {
        self.shared.accept_vote(vote, None)
    }

    /// What a `ProposeAction` request does: check an agent's proposal and,
    /// if it passes, sign and gossip this node's vote. Returns the vote id
    /// or the reason for refusing.
    pub fn propose_action(
        &self,
        token: &str,
        action: chain_core::GovAction,
        expires_at: u64,
        approvals: &[Approval],
    ) -> Result<Hash, String> {
        self.shared.propose(token, action, expires_at, approvals)
    }

    /// Agent proposals this node has seen, oldest first (the last 256).
    pub fn audit_log(&self) -> Vec<AuditEntry> {
        self.shared
            .agent
            .as_ref()
            .map(AgentGate::audit_log)
            .unwrap_or_default()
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
            slot_ms: self.slot_ms,
            started_ms: self.started_ms,
        }
    }

    /// Up to `limit` canonical blocks from height `from`, capped per reply.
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
                (_, Message::SubmitTx { tx: t }) => {
                    let reply = submission_reply(self.accept_tx(t, None));
                    tx.try_send(reply).is_ok()
                }
                (_, Message::SubmitVote { vote }) => {
                    let reply = submission_reply(self.accept_vote(vote, None));
                    tx.try_send(reply).is_ok()
                }
                (
                    _,
                    Message::ProposeAction {
                        token,
                        action,
                        expires_at,
                        approvals,
                    },
                ) => {
                    let reply = match self.propose(&token, action, expires_at, &approvals) {
                        Ok(id) => Message::Submitted { id },
                        Err(reason) => Message::Rejected { reason },
                    };
                    tx.try_send(reply).is_ok()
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
                from: ours.saturating_sub(SYNC_OVERLAP).max(1),
                limit: MAX_BLOCKS_PER_REPLY,
            });
        }
        Some(id)
    }

    fn on_message(&self, from: u64, msg: Message, reply: &mpsc::Sender<Message>) {
        match msg {
            Message::Tx { tx } => {
                let _ = self.accept_tx(tx, Some(from));
            }
            Message::Vote { vote } => {
                let _ = self.accept_vote(vote, Some(from));
            }
            Message::Block { block } => self.on_block(from, block, reply),
            Message::GetBlocks { from: start, limit } => {
                let blocks = self.blocks_from(start, limit);
                let _ = reply.try_send(Message::Blocks { blocks });
            }
            Message::Blocks { blocks } => self.on_blocks(blocks, reply),
            Message::Hello { .. }
            | Message::GetMetrics
            | Message::Metrics { .. }
            | Message::SubmitTx { .. }
            | Message::SubmitVote { .. }
            | Message::ProposeAction { .. }
            | Message::Submitted { .. }
            | Message::Rejected { .. }
            | Message::GetNodeInfo
            | Message::NodeInfo { .. } => {}
        }
    }

    /// Take a transaction from a peer (`from`) or a client (`None`): admit it
    /// to the mempool and gossip it on.
    fn accept_tx(&self, tx: Transaction, from: Option<u64>) -> Result<Hash, ChainError> {
        let id = tx.id();
        if !self.seen().insert(id) {
            return Err(ChainError::DuplicateTransaction);
        }
        let res = self.chain().submit_transaction(tx.clone());
        match &res {
            Ok(_) => self.broadcast(Message::Tx { tx }, from),
            Err(e) => {
                // Forget it, so it can be taken later if the reason was
                // temporary (a full mempool, a fee floor that comes down).
                self.seen().remove(&id);
                debug!(error = %e, "rejected transaction");
            }
        }
        res
    }

    fn propose(
        &self,
        token: &str,
        action: chain_core::GovAction,
        expires_at: u64,
        approvals: &[Approval],
    ) -> Result<Hash, String> {
        let Some(gate) = &self.agent else {
            return Err(
                "this node takes no agent proposals (start it with --agent-token-file)".into(),
            );
        };
        let reviewed = {
            let chain = self.chain();
            gate.review(&chain, token, action, expires_at, approvals, now_ms())
        };
        match reviewed {
            Ok(accepted) => {
                let mut entry = accepted.entry;
                let result = match self.accept_vote(accepted.vote, None) {
                    Ok(id) => Ok(id),
                    Err(e) => {
                        entry.outcome = "rejected".into();
                        entry.reason = Some(format!("vote not admitted: {e}"));
                        Err(format!("vote not admitted: {e}"))
                    }
                };
                gate.record(entry);
                result
            }
            Err(entry) => {
                let reason = entry.reason.clone().unwrap_or_default();
                gate.record(*entry);
                Err(reason)
            }
        }
    }

    fn accept_vote(&self, vote: GovVote, from: Option<u64>) -> Result<Hash, ChainError> {
        let id = vote.id();
        if !self.seen().insert(id) {
            return Err(ChainError::DuplicateVoteInPool);
        }
        let res = self.chain().submit_vote(vote.clone());
        match &res {
            Ok(_) => self.broadcast(Message::Vote { vote }, from),
            Err(e) => {
                self.seen().remove(&id);
                debug!(error = %e, "rejected vote");
            }
        }
        res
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
        let result = self.import(&mut self.chain(), block.clone());
        match result {
            Ok(ImportOutcome::Known) => {}
            Ok(outcome) => {
                debug!(height = h, ?outcome, "imported gossiped block");
                // Side-chain blocks are passed on too: peers need them to
                // apply fork choice themselves.
                self.broadcast(Message::Block { block }, Some(from));
            }
            Err(ChainError::UnknownParent) => {
                // We are behind or on another branch. Forget the block so it
                // can be taken again, and ask this peer for its recent
                // blocks, a little below where the branches may part.
                self.seen().remove(&hash);
                let ours = self.chain().height();
                let _ = reply.try_send(Message::GetBlocks {
                    from: ours
                        .min(h.saturating_sub(1))
                        .saturating_sub(SYNC_OVERLAP)
                        .max(1),
                    limit: MAX_BLOCKS_PER_REPLY,
                });
            }
            Err(e) => warn!(height = h, error = %e, "rejected gossiped block"),
        }
    }

    fn on_blocks(&self, blocks: Vec<Block>, reply: &mpsc::Sender<Message>) {
        let Some(first) = blocks.first().map(|b| b.header.height) else {
            return;
        };
        let full_batch = blocks.len() as u32 >= MAX_BLOCKS_PER_REPLY;
        let mut last = first;
        let mut chain = self.chain();
        for (i, block) in blocks.into_iter().enumerate() {
            let hash = block.hash();
            last = block.header.height;
            match self.import(&mut chain, block) {
                Ok(_) => {
                    self.seen().insert(hash);
                }
                Err(ChainError::UnknownParent) if i == 0 && first > 1 => {
                    // The fork point is further back: ask for an earlier
                    // window.
                    drop(chain);
                    let _ = reply.try_send(Message::GetBlocks {
                        from: first.saturating_sub(MAX_BLOCKS_PER_REPLY as u64).max(1),
                        limit: MAX_BLOCKS_PER_REPLY,
                    });
                    return;
                }
                Err(e) => {
                    warn!(height = last, error = %e, "sync: rejected block");
                    return;
                }
            }
        }
        drop(chain);
        if full_batch {
            let _ = reply.try_send(Message::GetBlocks {
                from: last + 1,
                limit: MAX_BLOCKS_PER_REPLY,
            });
        }
    }

    /// Import `block` and, when it changes the canonical branch, write the
    /// changed part of that branch to the block store.
    fn import(&self, chain: &mut Chain, block: Block) -> Result<ImportOutcome, ChainError> {
        let before = chain.height();
        let outcome = chain.import_block(block)?;
        self.persist(chain, before, outcome);
        Ok(outcome)
    }

    /// Bring the store in line with the canonical branch after an import
    /// that started at height `before`.
    fn persist(&self, chain: &Chain, before: u64, outcome: ImportOutcome) {
        let Some(store) = &self.store else { return };
        let from = match outcome {
            ImportOutcome::Extended => chain.height(),
            // `depth` blocks from height `before + 1 - depth` were replaced.
            ImportOutcome::Reorg { depth } => (before + 1).saturating_sub(depth).max(1),
            ImportOutcome::Known | ImportOutcome::SideChain => return,
        };
        if let Err(e) = store.save_canonical(chain, from) {
            warn!(from, error = %e, "could not store blocks");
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

    /// Produce a block in each slot this validator owns. The loop wakes a
    /// few times per slot, so a block goes out soon after its slot starts.
    async fn produce_loop(self: Arc<Self>, kp: Keypair, slot_ms: u64) {
        let me = kp.address();
        let mut tick = tokio::time::interval(Duration::from_millis((slot_ms / 4).max(10)));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_slot = 0;
        loop {
            tick.tick().await;
            let now = now_ms();
            let block = {
                let mut chain = self.chain();
                let slot = chain.slot_at(now);
                if slot <= last_slot || slot <= chain.tip().header.slot {
                    continue;
                }
                if chain.slot_owner(slot) != me {
                    continue;
                }
                // Just started and no peer has said hello yet: wait a while
                // to learn the network's height, so a restarted validator
                // does not build on its stale tip first.
                if self.expects_peers
                    && self.peers.lock().unwrap().is_empty()
                    && now < self.started_ms.saturating_add(10 * slot_ms)
                {
                    continue;
                }
                last_slot = slot;
                let before = chain.height();
                let block = chain.produce_block(&kp, now);
                if block.is_ok() {
                    self.persist(&chain, before, ImportOutcome::Extended);
                }
                block
            };
            match block {
                Ok(block) => {
                    info!(
                        height = block.header.height,
                        slot = block.header.slot,
                        txs = block.txs.len(),
                        votes = block.votes.len(),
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

fn submission_reply(res: Result<Hash, ChainError>) -> Message {
    match res {
        Ok(id) => Message::Submitted { id },
        Err(e) => Message::Rejected {
            reason: e.to_string(),
        },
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
