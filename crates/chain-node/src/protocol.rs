use chain_core::{Block, ChainMetrics, GovVote, Hash, Transaction};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const PROTOCOL_VERSION: u32 = 2;

/// Largest frame accepted from a peer. Bigger frames close the connection
/// before any of the body is read, so a peer cannot make us buffer
/// unbounded data.
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

/// Most blocks sent in one `Blocks` reply.
pub const MAX_BLOCKS_PER_REPLY: u32 = 128;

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
    fn wire_format_is_tagged_json() {
        let json = serde_json::to_string(&Message::GetMetrics).unwrap();
        assert_eq!(json, r#"{"type":"get_metrics"}"#);
    }
}
