use chain_core::{Address, Block, ChainMetrics, GovVote, Hash, Transaction};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const PROTOCOL_VERSION: u32 = 2;

/// Largest frame accepted from a peer. Bigger frames close the connection
/// before any of the body is read, so a peer cannot make us buffer
/// unbounded data.
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

/// Most blocks sent in one `Blocks` reply.
pub const MAX_BLOCKS_PER_REPLY: u32 = 128;

/// Room kept free in a `Blocks` frame for its JSON envelope (`type`, the
/// array brackets and commas). Blocks are packed into what is left.
const REPLY_ENVELOPE_MARGIN: usize = 64 * 1024;

/// Most bytes of block JSON in one `Blocks` reply. Blocks vary in size with
/// their transactions, so the reply is also capped by bytes: a count alone
/// can exceed `MAX_FRAME_BYTES` and the frame would then never be sent.
pub const MAX_REPLY_BYTES: usize = MAX_FRAME_BYTES - REPLY_ENVELOPE_MARGIN;

// Checked at compile time: the reply budget must leave room in the frame.
const _: () = assert!(MAX_REPLY_BYTES + REPLY_ENVELOPE_MARGIN == MAX_FRAME_BYTES);
const _: () = assert!(REPLY_ENVELOPE_MARGIN >= 4096);

/// Keep the longest prefix of `items` whose sizes, with one separator byte
/// each, fit in `budget` bytes. Stops at the first item that does not fit,
/// so the order of the chain is kept and there are no gaps.
pub fn fit_within<T>(
    items: impl IntoIterator<Item = T>,
    budget: usize,
    size: impl Fn(&T) -> usize,
) -> Vec<T> {
    let mut kept = Vec::new();
    let mut used = 0usize;
    for item in items {
        let need = size(&item).saturating_add(1);
        if used.saturating_add(need) > budget {
            break;
        }
        used += need;
        kept.push(item);
    }
    kept
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message {
    /// First message on every peer connection, in both directions.
    Hello {
        version: u32,
        genesis: Hash,
        height: u64,
    },
    Tx {
        tx: Transaction,
    },
    Block {
        block: Block,
    },
    /// Gossip a governance vote.
    Vote {
        vote: GovVote,
    },
    /// Ask for blocks starting at `from`, at most `limit` of them.
    GetBlocks {
        from: u64,
        limit: u32,
    },
    Blocks {
        blocks: Vec<Block>,
    },
    /// Read-only metrics request. Allowed before `Hello`, so monitoring
    /// clients (such as the Python agents) need not join as peers.
    GetMetrics,
    Metrics {
        metrics: ChainMetrics,
    },
    /// Client submissions, allowed before `Hello`. Both are signed by their
    /// author, so the node checks them like gossip and answers with
    /// `Submitted` or `Rejected`.
    SubmitTx {
        tx: Transaction,
    },
    SubmitVote {
        vote: GovVote,
    },
    Submitted {
        id: Hash,
    },
    Rejected {
        reason: String,
    },
    /// Read-only request for a description of the answering node: its
    /// validator key, peers and timing. Allowed before `Hello`, like
    /// `GetMetrics`; the operator console reads nodes this way.
    GetNodeInfo,
    NodeInfo {
        info: NodeInfo,
    },
}

/// What a node says about itself in answer to `GetNodeInfo`. It describes
/// this one node, not the network: nothing here has gone through consensus.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeInfo {
    pub protocol_version: u32,
    pub genesis: Hash,
    /// Address of the key this node produces blocks with, if it is a
    /// validator.
    pub validator: Option<Address>,
    /// How many peers completed the handshake. Only the count: anyone may
    /// ask before `hello`, and peer addresses are not theirs to read.
    pub peer_count: u64,
    /// Highest height any peer has claimed.
    pub best_peer_height: u64,
    pub slot_ms: u64,
    /// When the node started, in milliseconds since the Unix epoch, by the
    /// node's own clock.
    pub started_ms: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("frame of {0} bytes exceeds the limit of {MAX_FRAME_BYTES}")]
    TooLarge(usize),
    #[error("bad message: {0}")]
    Json(serde_json::Error),
}

pub async fn read_message<R: AsyncRead + Unpin>(r: &mut R) -> Result<Message, FrameError> {
    let len = r.read_u32().await? as usize;
    if len > MAX_FRAME_BYTES {
        return Err(FrameError::TooLarge(len));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).await?;
    serde_json::from_slice(&buf).map_err(FrameError::Json)
}

pub async fn write_message<W: AsyncWrite + Unpin>(
    w: &mut W,
    msg: &Message,
) -> Result<(), FrameError> {
    let body = serde_json::to_vec(msg).map_err(FrameError::Json)?;
    if body.len() > MAX_FRAME_BYTES {
        return Err(FrameError::TooLarge(body.len()));
    }
    w.write_u32(body.len() as u32).await?;
    w.write_all(&body).await?;
    w.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chain_core::Keypair;

    #[tokio::test]
    async fn round_trip_and_size_limit() {
        let kp = Keypair::insecure_from_label("a");
        let tx = Transaction::new_signed(&kp, kp.address(), 1, 1, 0);
        let msgs = vec![
            Message::Hello {
                version: PROTOCOL_VERSION,
                genesis: Hash::ZERO,
                height: 3,
            },
            Message::Tx { tx },
            Message::Vote {
                vote: chain_core::GovVote::new_signed(
                    &kp,
                    chain_core::GovAction::SetFeeFloor { floor: 2 },
                    9,
                ),
            },
            Message::GetBlocks { from: 1, limit: 5 },
            Message::GetMetrics,
            Message::GetNodeInfo,
            Message::NodeInfo {
                info: NodeInfo {
                    protocol_version: PROTOCOL_VERSION,
                    genesis: Hash::ZERO,
                    validator: Some(kp.address()),
                    peer_count: 1,
                    best_peer_height: 3,
                    slot_ms: 1_000,
                    started_ms: 42,
                },
            },
        ];
        let mut buf = Vec::new();
        for m in &msgs {
            write_message(&mut buf, m).await.unwrap();
        }
        let mut r = buf.as_slice();
        for m in &msgs {
            assert_eq!(&read_message(&mut r).await.unwrap(), m);
        }

        let mut big = Vec::new();
        big.extend_from_slice(&((MAX_FRAME_BYTES as u32) + 1).to_be_bytes());
        assert!(matches!(
            read_message(&mut big.as_slice()).await,
            Err(FrameError::TooLarge(_))
        ));
    }

    #[test]
    fn fit_within_keeps_a_prefix_inside_the_budget() {
        // Sizes 10, 20, 30; each costs size + 1 separator byte.
        let sizes = [10usize, 20, 30];
        let kept = fit_within(sizes.iter().copied(), 32, |s| *s);
        assert_eq!(kept, vec![10, 20], "11 + 21 = 32 fits exactly");

        let kept = fit_within(sizes.iter().copied(), 31, |s| *s);
        assert_eq!(kept, vec![10], "21 more would need 32 > 31");

        let kept = fit_within(sizes.iter().copied(), 63, |s| *s);
        assert_eq!(kept, vec![10, 20, 30]);

        let kept = fit_within(sizes.iter().copied(), 62, |s| *s);
        assert_eq!(kept, vec![10, 20], "a gap is never skipped over");
    }

    #[test]
    fn fit_within_stops_at_first_oversize_item() {
        // A big item in the middle ends the prefix; later small items are
        // not taken, so the reply stays a contiguous run of the chain.
        let sizes = [5usize, 500, 1];
        let kept = fit_within(sizes.iter().copied(), 100, |s| *s);
        assert_eq!(kept, vec![5]);
    }

    #[test]
    fn fit_within_handles_empty_and_zero_budget() {
        let none: Vec<usize> = fit_within(std::iter::empty::<usize>(), 100, |s| *s);
        assert!(none.is_empty());
        let kept = fit_within([0usize], 0, |s| *s);
        assert!(kept.is_empty(), "even a zero-size item needs its separator");
    }

    #[test]
    fn wire_format_is_tagged_json() {
        let json = serde_json::to_string(&Message::GetMetrics).unwrap();
        assert_eq!(json, r#"{"type":"get_metrics"}"#);
        let json = serde_json::to_string(&Message::GetNodeInfo).unwrap();
        assert_eq!(json, r#"{"type":"get_node_info"}"#);
    }
}
