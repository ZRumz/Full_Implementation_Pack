//! Blocks on disk, so a node that restarts keeps its chain.
//!
//! The layout is one JSON file per height, `blocks/<height>.json`, plus a
//! `genesis` file with the genesis hash the directory belongs to. Files are
//! written to a temporary name and renamed, so a crash never leaves half a
//! block. On start the blocks are imported again through
//! [`chain_core::Chain::import_block`], so a damaged or edited file is
//! caught by the same checks as a block from a peer.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use anyhow::{bail, Context};
use chain_core::{Block, Chain, Hash, ImportOutcome};
use tracing::warn;

pub struct BlockStore {
    blocks: PathBuf,
    /// Highest height whose block, and every block below it, is on disk.
    /// A write that fails leaves this behind the tip, and the next save
    /// starts from here, so a gap is filled instead of left behind.
    stored: AtomicU64,
    /// Serializes writes. Held while files are written and synced, never
    /// together with the chain lock: a save reads the chain in short steps.
    write_lock: Mutex<()>,
}

impl BlockStore {
    /// Open (or create) `dir` for the chain with this genesis hash. Refuses a
    /// directory that holds another chain.
    pub fn open(dir: &Path, genesis: Hash) -> anyhow::Result<Self> {
        let blocks = dir.join("blocks");
        fs::create_dir_all(&blocks)
            .with_context(|| format!("cannot create data directory {}", blocks.display()))?;
        let marker = dir.join("genesis");
        match fs::read_to_string(&marker) {
            Ok(text) => {
                let stored = text.trim();
                if stored != genesis.to_hex() {
                    bail!(
                        "data directory {} holds a chain with genesis {stored}, but this node is \
                         configured for genesis {genesis}; start with an empty directory \
                         (with Docker: docker compose down -v)",
                        dir.display()
                    );
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                write_atomic(&marker, genesis.to_hex().as_bytes())?;
            }
            Err(e) => return Err(e).context("cannot read the genesis marker"),
        }
        Ok(BlockStore {
            blocks,
            stored: AtomicU64::new(0),
            write_lock: Mutex::new(()),
        })
    }

    fn path(&self, height: u64) -> PathBuf {
        self.blocks.join(format!("{height}.json"))
    }

    /// Import every stored block into `chain`, in order. Stops at the first
    /// missing or invalid block and deletes the files from there on, so they
    /// are written again as the node catches up. Returns how many blocks
    /// were imported.
    pub fn load_into(&self, chain: &mut Chain) -> anyhow::Result<u64> {
        let mut loaded = 0;
        loop {
            let h = chain.height() + 1;
            let path = self.path(h);
            let bytes = match fs::read(&path) {
                Ok(b) => b,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(e) => return Err(e).with_context(|| format!("cannot read {}", path.display())),
            };
            let block: Block = match serde_json::from_slice(&bytes) {
                Ok(b) => b,
                Err(e) => {
                    warn!(height = h, error = %e, "unreadable stored block; dropping it and later ones");
                    self.truncate_from(h)?;
                    break;
                }
            };
            match chain.import_block(block) {
                Ok(ImportOutcome::Extended) => {}
                Ok(outcome) => {
                    warn!(
                        height = h,
                        ?outcome,
                        "stored block does not extend the chain; dropping it and later ones"
                    );
                    self.truncate_from(h)?;
                    break;
                }
                Err(e) => {
                    warn!(height = h, error = %e, "invalid stored block; dropping it and later ones");
                    self.truncate_from(h)?;
                    break;
                }
            }
            loaded += 1;
        }
        self.stored.store(chain.height(), Ordering::Relaxed);
        Ok(loaded)
    }

    /// Write (or overwrite) the block at its height.
    pub fn save(&self, block: &Block) -> anyhow::Result<()> {
        let bytes = serde_json::to_vec(block)?;
        write_atomic(&self.path(block.header.height), &bytes)
    }

    /// Write the canonical blocks of `chain` from height `from` up to its
    /// tip, and delete any stored block above the tip. Called after the tip
    /// moves, including after a reorg that replaced blocks from `from` on.
    ///
    /// The chain lock is taken only to read the tip and each block, never
    /// across a write, so a slow disk does not stall imports. Saves are
    /// serialized, and each one reads the chain when it runs, so the last
    /// save to finish leaves the files matching the newest chain state.
    pub fn save_canonical(&self, chain: &Mutex<Chain>, from: u64) -> anyhow::Result<()> {
        let _writing = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let tip = chain
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .height();
        // Start at the first height not known to be on disk, if that is
        // lower: an earlier write may have failed.
        let first = from.min(self.stored.load(Ordering::Relaxed) + 1).max(1);
        self.stored.store(first - 1, Ordering::Relaxed);
        for h in first..=tip {
            let block = chain
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .block(h)
                .cloned();
            if let Some(block) = block {
                self.save(&block)?;
                self.stored.store(h, Ordering::Relaxed);
            }
        }
        // Stored heights are contiguous, so a file just above the tip is the
        // only sign that some are left over from a longer branch.
        if self.path(tip + 1).exists() {
            self.truncate_from(tip + 1)?;
        }
        Ok(())
    }

    fn truncate_from(&self, height: u64) -> anyhow::Result<()> {
        for entry in fs::read_dir(&self.blocks)? {
            let path = entry?.path();
            let h = path
                .file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| s.parse::<u64>().ok());
            if h.is_some_and(|h| h >= height) {
                fs::remove_file(&path)?;
            }
        }
        Ok(())
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut f =
        fs::File::create(&tmp).with_context(|| format!("cannot write {}", tmp.display()))?;
    f.write_all(bytes)?;
    f.sync_all()?;
    fs::rename(&tmp, path).with_context(|| format!("cannot write {}", path.display()))?;
    // Sync the directory too, so the rename itself survives a power loss.
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chain_core::{GenesisConfig, Keypair};

    fn chain_with(n: u64) -> Chain {
        let v = Keypair::insecure_from_label("v0");
        let mut chain = Chain::new(GenesisConfig::new(vec![v.address()], vec![])).unwrap();
        for i in 1..=n {
            chain.produce_block(&v, i * 1_000).unwrap();
        }
        chain
    }

    fn temp_dir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("agentnet-store-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn a_missed_write_is_filled_by_the_next_save() {
        let dir = temp_dir("gap");
        let chain = chain_with(5);
        let store = BlockStore::open(&dir, chain.genesis_hash()).unwrap();
        let shared = Mutex::new(chain);
        // Heights 1 to 4 were never written, as after a failed write; the
        // save for height 5 must write them too.
        store.save_canonical(&shared, 5).unwrap();
        let mut again = chain_with(0);
        assert_eq!(store.load_into(&mut again).unwrap(), 5);
        assert_eq!(again.tip().hash(), shared.lock().unwrap().tip().hash());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_shorter_branch_removes_the_files_above_it() {
        let dir = temp_dir("shorter");
        let long = Mutex::new(chain_with(5));
        let store = BlockStore::open(&dir, long.lock().unwrap().genesis_hash()).unwrap();
        store.save_canonical(&long, 1).unwrap();
        // The canonical branch is now 3 blocks long, replacing 4 and 5.
        let short = Mutex::new(chain_with(3));
        store.save_canonical(&short, 4).unwrap();
        let mut again = chain_with(0);
        assert_eq!(store.load_into(&mut again).unwrap(), 3);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn saves_run_alongside_the_chain_without_losing_the_tip() {
        use std::sync::Arc;

        let dir = temp_dir("concurrent");
        let v = Keypair::insecure_from_label("v0");
        let chain = Chain::new(GenesisConfig::new(vec![v.address()], vec![])).unwrap();
        let store = Arc::new(BlockStore::open(&dir, chain.genesis_hash()).unwrap());
        let genesis = chain.genesis_hash();
        let shared = Arc::new(Mutex::new(chain));

        // One thread extends the chain; others save while it grows, as the
        // node does when a block arrives during a save.
        let writers: Vec<_> = (0..3)
            .map(|_| {
                let (store, shared) = (store.clone(), shared.clone());
                std::thread::spawn(move || {
                    for _ in 0..30 {
                        store.save_canonical(&shared, 1).unwrap();
                    }
                })
            })
            .collect();
        for i in 1..=30u64 {
            shared.lock().unwrap().produce_block(&v, i * 1_000).unwrap();
        }
        for w in writers {
            w.join().unwrap();
        }
        // A last save after all writers are done leaves the newest state.
        store.save_canonical(&shared, 1).unwrap();

        let mut again = Chain::new(GenesisConfig::new(vec![v.address()], vec![])).unwrap();
        assert_eq!(genesis, again.genesis_hash());
        assert_eq!(store.load_into(&mut again).unwrap(), 30);
        assert_eq!(again.tip().hash(), shared.lock().unwrap().tip().hash());
        let _ = fs::remove_dir_all(&dir);
    }
}
