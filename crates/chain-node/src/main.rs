//! `agentnet-node`: run one node of an agentnet network.
//!
//! Keys come from files: `--key-file` holds this node's secret key (mode
//! `0600`) and `--validators-file` lists the validators' public keys. Make
//! them with `agentnet-node keygen`. The node has no way to derive a key from
//! a label, so a key cannot be guessed from a name.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context};
use chain_core::consensus::ValidatorSet;
use chain_core::{Address, GenesisConfig, GovAction, Hash, Keypair};
use chain_node::agent::{AgentConfig, Approval};
use chain_node::dagnet::{DagNet, RoundStore, ROUND_EVERY};
use chain_node::keys::{self, NamedValidator};
use chain_node::{Node, NodeConfig};
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    version,
    about = "Run an agentnet node",
    args_conflicts_with_subcommands = true
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    #[command(flatten)]
    run: Args,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Make one secret key file per NAME in --out (mode 0600, never
    /// overwritten) and print a validators file line (`NAME HEX`) for each.
    Keygen {
        /// Directory for the key files; created if missing.
        #[arg(long)]
        out: PathBuf,
        /// Also write the printed lines to this validators file in --out.
        #[arg(long)]
        validators_file: Option<String>,
        #[arg(required = true)]
        names: Vec<String>,
    },
    /// Sign a human approval for a validator-set change and print it as
    /// JSON, for an agent to send with its proposal.
    Approve {
        /// The approver's secret key file (mode 0600).
        #[arg(long)]
        key_file: PathBuf,
        /// Genesis hash of the chain (shown by get_node_info and the console).
        #[arg(long)]
        genesis: String,
        /// The action as JSON, e.g. '{"kind":"remove_validator","address":"…"}'.
        #[arg(long)]
        action: String,
        /// Last block the approval is good for.
        #[arg(long)]
        expires_at: u64,
    },
}

#[derive(clap::Args, Debug)]
struct Args {
    /// Address to listen on for peers.
    #[arg(long, default_value = "127.0.0.1:7000")]
    listen: SocketAddr,
    /// Peer to dial, as `ip:port` or `host:port` (for example a Docker
    /// service name); repeat for several.
    #[arg(long = "peer")]
    peers: Vec<String>,
    /// Validators' public keys in schedule order, one per line as `HEX` or
    /// `NAME HEX`. Must be the same on every node: it is part of the genesis.
    #[arg(long)]
    validators_file: Option<PathBuf>,
    /// This node's secret validator key (32 bytes, raw or hex; mode 0600).
    /// Omit to run a node that follows the chain without producing blocks.
    #[arg(long)]
    key_file: Option<PathBuf>,
    /// Genesis balance as ADDRESS=AMOUNT (hex address); repeat for several.
    #[arg(long = "alloc")]
    allocs: Vec<String>,
    /// Slot length in milliseconds. Part of the genesis: must be the same on
    /// every node.
    #[arg(long, default_value_t = 1_000)]
    slot_ms: u64,
    #[arg(long, default_value_t = 1)]
    fee_floor: u64,
    /// Governance never shrinks the validator set below this. Part of the
    /// genesis. The default, 4, is the smallest set that survives one
    /// faulty validator (n >= 3f + 1).
    #[arg(long, default_value_t = chain_core::governance::DEFAULT_MIN_VALIDATORS)]
    min_validators: usize,
    /// Blocks between two validator removals. Part of the genesis.
    #[arg(long, default_value_t = chain_core::governance::DEFAULT_REMOVAL_WINDOW_BLOCKS)]
    removal_window_blocks: u64,
    /// Hex address that governance may add as a validator; repeat for
    /// several. Part of the genesis; later changes go through governance.
    #[arg(long = "allow-validator")]
    allow_validators: Vec<String>,
    /// Keep blocks in this directory so a restart resumes from them. The DAG
    /// round counter is kept here too.
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Seconds between metrics log lines; 0 turns them off.
    #[arg(long, default_value_t = 10)]
    metrics_every: u64,
    /// Also run DAG gossip and checkpoint finality beside the PoA chain. PoA
    /// still makes every block; the DAG only orders and finalizes checkpoints.
    /// Needs --key-file, and every validator must run with it.
    #[arg(long)]
    dag: bool,
    /// Address the DAG gossip listens on.
    #[arg(long, default_value = "127.0.0.1:7100")]
    dag_listen: SocketAddr,
    /// File holding the token agents must send with ProposeAction (at least
    /// 16 characters, mode 0600). Without it the node refuses all agent
    /// proposals. Needs --key-file: the node signs the votes itself.
    #[arg(long)]
    agent_token_file: Option<PathBuf>,
    /// Public keys of the humans who approve validator-set changes, in the
    /// validators-file format. Without it such changes are always refused.
    #[arg(long)]
    approvers_file: Option<PathBuf>,
    /// Approvals a validator-set change needs; default: a majority of the
    /// approvers.
    #[arg(long)]
    approvals_needed: Option<usize>,
    /// Append one JSON line per agent proposal here; default:
    /// DATA_DIR/audit.jsonl when --data-dir is set.
    #[arg(long)]
    audit_log: Option<PathBuf>,
    /// Allow --dag without --data-dir: the DAG and its round counter are then
    /// lost on restart, and a restarted validator may sign a round twice.
    /// For tests only.
    #[arg(long)]
    ephemeral_dag: bool,
    /// Another validator's DAG endpoint as NAME=HOST:PORT, where NAME is a
    /// name from --validators-file or a hex address; repeat for each.
    #[arg(long = "dag-peer")]
    dag_peers: Vec<String>,
}

/// The DAG side of a node: the gossip endpoint and where its round counter is kept.
struct DagRunner {
    net: DagNet,
    store: Option<RoundStore>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let cli = Cli::parse();
    if let Some(Command::Keygen {
        out,
        validators_file,
        names,
    }) = cli.command
    {
        return keygen(&out, validators_file.as_deref(), &names);
    }
    if let Some(Command::Approve {
        key_file,
        genesis,
        action,
        expires_at,
    }) = cli.command
    {
        let kp = keys::read_key_file(&key_file)?;
        let genesis = Hash::from_hex(&genesis).context("--genesis must be a hex hash")?;
        let action: GovAction = serde_json::from_str(&action).context("--action")?;
        let approval = Approval::new_signed(&kp, &genesis, &action, expires_at);
        println!("{}", serde_json::to_string(&approval)?);
        return Ok(());
    }
    let args = cli.run;
    if args.dag && args.data_dir.is_none() && !args.ephemeral_dag {
        bail!(
            "--dag needs --data-dir: without it a restarted validator could sign a DAG round \
             it already signed (use --ephemeral-dag only for tests)"
        );
    }

    let named = keys::read_validators_file(
        args.validators_file
            .as_deref()
            .context("--validators-file is required (make one with `agentnet-node keygen`)")?,
    )?;
    let validators: Vec<Address> = named.iter().map(|v| v.address).collect();
    let key = match &args.key_file {
        Some(path) => {
            let kp = keys::read_key_file(path)?;
            if !validators.contains(&kp.address()) {
                bail!(
                    "the key in {} ({}) is not in the validators file",
                    path.display(),
                    kp.address()
                );
            }
            Some(kp)
        }
        None => None,
    };
    let allocations = args
        .allocs
        .iter()
        .map(|a| {
            let (addr, amount) = a
                .split_once('=')
                .context("--alloc must be ADDRESS=AMOUNT")?;
            Ok((
                Address::from_hex(addr).with_context(|| format!("--alloc address {addr}"))?,
                amount.parse()?,
            ))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let mut genesis = GenesisConfig::new(validators.clone(), allocations);
    genesis.fee_floor = args.fee_floor;
    genesis.slot_ms = args.slot_ms;
    genesis.governance.min_validators = args.min_validators;
    genesis.governance.removal_window_blocks = args.removal_window_blocks;
    genesis.governance.validator_allowlist = args
        .allow_validators
        .iter()
        .map(|a| Address::from_hex(a).with_context(|| format!("--allow-validator {a}")))
        .collect::<anyhow::Result<Vec<_>>>()?;

    let data_dir = args.data_dir.clone();
    let mut cfg = NodeConfig::new(args.listen, genesis);
    cfg.peer_hosts = args.peers;
    cfg.validator = key.clone();
    if let Some(path) = &args.agent_token_file {
        let approvers: Vec<Address> = match &args.approvers_file {
            Some(f) => keys::read_validators_file(f)?
                .into_iter()
                .map(|v| v.address)
                .collect(),
            None => vec![],
        };
        let needed = args.approvals_needed.unwrap_or(approvers.len() / 2 + 1);
        cfg.agent = Some(AgentConfig {
            token: keys::read_secret_text(path)?,
            approvers,
            approvals_needed: needed,
            audit_file: args
                .audit_log
                .clone()
                .or_else(|| args.data_dir.as_ref().map(|d| d.join("audit.jsonl"))),
        });
    }
    cfg.data_dir = args.data_dir;
    let node = Node::start(cfg).await?;

    let dag = if args.dag {
        let key = key.context("--dag needs --key-file: only validators take part in DAG gossip")?;
        Some(
            start_dag(
                args.dag_listen,
                &args.dag_peers,
                key,
                &named,
                data_dir.as_deref(),
            )
            .await?,
        )
    } else {
        None
    };

    let mut status = tokio::time::interval(Duration::from_secs(args.metrics_every.max(1)));
    let mut round = tokio::time::interval(ROUND_EVERY);
    loop {
        tokio::select! {
            _ = status.tick(), if args.metrics_every > 0 => {
                let m = node.metrics();
                tracing::info!(
                    height = m.height,
                    peers = node.peer_count(),
                    validators = m.validators.len(),
                    fee_floor = m.fee_floor,
                    mempool = m.mempool_size,
                    proposals = m.pending_proposals.len(),
                    "status"
                );
                if let Some(d) = &dag {
                    tracing::info!(
                        round = d.net.next_round(),
                        final_height = d.net.with_node(|n| n.final_height()),
                        connected = d.net.connected(),
                        dropped_full = d.net.dropped_full(),
                        dropped_offline = d.net.dropped_offline(),
                        equivocations = d.net.with_node(|n| n.dag().evidence().len()),
                        evidence_dropped = d.net.with_node(|n| n.dag().evidence_dropped()),
                        checkpoint_conflicts = d.net.with_node(|n| n.checkpoint_conflicts()),
                        finality_digest_mismatch = d.net.with_node(|n| n.finality_digest_mismatch()),
                        "dag"
                    );
                    if let Some(m) = d.net.with_node(|n| n.digest_mismatch().cloned()) {
                        tracing::error!(
                            height = m.height,
                            local = %m.local,
                            certified = %m.certified,
                            "a quorum certified another checkpoint digest than this node computed; \
                             ordering is stopped (fail-stop). Check this node's data dir and build."
                        );
                    }
                    if d.net.with_node(|n| n.checkpoint_conflicts()) > 0 {
                        tracing::error!(
                            "this node computed a checkpoint digest other than one it signed \
                             before; it refused to sign it (see dag-signed.jsonl)"
                        );
                    }
                }
            }
            _ = round.tick(), if dag.is_some() => {
                if let Some(d) = &dag {
                    if let Err(e) = dag_step(d, &node) {
                        tracing::error!(error = %e, "dag round not proposed");
                    }
                }
            }
            _ = shutdown_signal() => break,
        }
    }
    Ok(())
}

/// Starts DAG gossip, dials the other validators and resumes the round
/// counter from `data_dir`. Without `data_dir` (only with --ephemeral-dag)
/// the counter starts at 0 on every start, and a restarted validator may
/// sign a round it signed before.
async fn start_dag(
    listen: SocketAddr,
    peers: &[String],
    key: Keypair,
    named: &[NamedValidator],
    data_dir: Option<&Path>,
) -> anyhow::Result<DagRunner> {
    let set = ValidatorSet::new(named.iter().map(|v| v.address).collect())?;
    let net = DagNet::bind(key, set, listen).await?;
    // restore before any peer is dialed, so no live vertex can arrive first
    let store = match data_dir {
        Some(dir) => {
            let restored = net.restore_from(dir)?;
            tracing::info!(restored, "dag vertices restored from disk");
            let store = RoundStore::open(dir);
            net.resume_at(store.load()?);
            Some(store)
        }
        None => {
            tracing::warn!("--ephemeral-dag: the DAG and the round counter are not kept across restarts; tests only");
            None
        }
    };
    for spec in peers {
        let (who, hostport) = spec
            .split_once('=')
            .context("--dag-peer must be NAME=HOST:PORT")?;
        let addr = tokio::net::lookup_host(hostport)
            .await
            .with_context(|| format!("resolving {hostport}"))?
            .next()
            .with_context(|| format!("{hostport} has no address"))?;
        net.add_peer(keys::resolve(named, who)?, addr)?;
    }
    tracing::info!(listen = %net.local_addr(), round = net.next_round(), "dag gossip started");
    Ok(DagRunner { net, store })
}

/// One DAG step. The payload is this node's view of the PoA chain tip, so
/// finalized checkpoints show which tip each validator had.
fn dag_step(dag: &DagRunner, node: &Node) -> anyhow::Result<()> {
    let m = node.metrics();
    let payload = Hash::digest(&[&m.height.to_be_bytes()[..], &m.tip_hash.0[..]].concat());
    let store = dag.store.as_ref();
    let proposed = dag.net.step(payload, |next| match store {
        Some(s) => s.save(next),
        None => Ok(()),
    })?;
    if let Some(r) = proposed {
        tracing::debug!(round = r, "dag round proposed");
    }
    Ok(())
}

/// `agentnet-node keygen`: fresh keys, one file per name.
fn keygen(out: &Path, validators_file: Option<&str>, names: &[String]) -> anyhow::Result<()> {
    std::fs::create_dir_all(out).with_context(|| format!("cannot create {}", out.display()))?;
    let mut lines = String::new();
    for name in names {
        if name.is_empty() || name.contains(['/', '\\', ' ']) || name.starts_with('.') {
            bail!("{name:?} cannot be used as a key file name");
        }
        let kp = keys::generate()?;
        keys::write_key_file(&out.join(format!("{name}.key")), &kp)?;
        lines.push_str(&format!("{name} {}\n", kp.address()));
    }
    print!("{lines}");
    if let Some(file) = validators_file {
        let path = out.join(file);
        std::fs::write(&path, &lines)
            .with_context(|| format!("cannot write {}", path.display()))?;
    }
    Ok(())
}

/// Ctrl-C, or SIGTERM where there is one (what `docker stop` sends), so a
/// container stops at once instead of being killed after a timeout.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}
