//! `agentnet-node`: run one node of a local development network.
//!
//! Keys come from labels (`--validators v0,v1,v2 --key v0`), which is only
//! safe for local testing: anyone who knows a label can sign with it.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{bail, Context};
use chain_core::{GenesisConfig, Keypair};
use chain_node::{Node, NodeConfig};
use clap::Parser;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(version, about = "Run an agentnet development node")]
struct Args {
    /// Address to listen on for peers.
    #[arg(long, default_value = "127.0.0.1:7000")]
    listen: SocketAddr,
    /// Peer to dial, as `ip:port` or `host:port` (for example a Docker
    /// service name); repeat for several.
    #[arg(long = "peer")]
    peers: Vec<String>,
    /// Comma-separated validator labels, in schedule order. Must be the same
    /// on every node.
    #[arg(long, value_delimiter = ',', default_value = "v0,v1,v2")]
    validators: Vec<String>,
    /// Label of this node's validator key. Omit to run a non-validating node.
    #[arg(long)]
    key: Option<String>,
    /// Genesis balance as LABEL=AMOUNT; repeat for several.
    #[arg(long = "alloc", default_values_t = ["alice=1000000".to_string()])]
    allocs: Vec<String>,
    /// Slot length in milliseconds. Part of the genesis: must be the same on
    /// every node.
    #[arg(long, default_value_t = 1_000)]
    slot_ms: u64,
    #[arg(long, default_value_t = 1)]
    fee_floor: u64,
    /// Keep blocks in this directory so a restart resumes from them.
    #[arg(long)]
    data_dir: Option<std::path::PathBuf>,
    /// Seconds between metrics log lines; 0 turns them off.
    #[arg(long, default_value_t = 10)]
    metrics_every: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let args = Args::parse();

    if let Some(k) = &args.key {
        if !args.validators.contains(k) {
            bail!("--key {k} is not in --validators");
        }
    }
    let validators = args
        .validators
        .iter()
        .map(|l| Keypair::insecure_from_label(l).address())
        .collect();
    let allocations = args
        .allocs
        .iter()
        .map(|a| {
            let (label, amount) = a.split_once('=').context("--alloc must be LABEL=AMOUNT")?;
            Ok((
                Keypair::insecure_from_label(label).address(),
                amount.parse()?,
            ))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let mut genesis = GenesisConfig::new(validators, allocations);
    genesis.fee_floor = args.fee_floor;
    genesis.slot_ms = args.slot_ms;

    let mut cfg = NodeConfig::new(args.listen, genesis);
    cfg.peer_hosts = args.peers;
    cfg.validator = args.key.as_deref().map(Keypair::insecure_from_label);
    cfg.data_dir = args.data_dir;
    let node = Node::start(cfg).await?;

    if args.metrics_every > 0 {
        let mut tick = tokio::time::interval(Duration::from_secs(args.metrics_every));
        loop {
            tokio::select! {
                _ = tick.tick() => {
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
                }
                _ = shutdown_signal() => break,
            }
        }
    } else {
        shutdown_signal().await;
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
