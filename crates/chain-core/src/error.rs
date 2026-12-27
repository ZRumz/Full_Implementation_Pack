use thiserror::Error;

pub type Result<T> = std::result::Result<T, ChainError>;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ChainError {
    #[error("invalid signature")]
    InvalidSignature,
    #[error("invalid public key")]
    InvalidPublicKey,
    #[error("invalid hex: {0}")]
    InvalidHex(String),
    #[error("nonce mismatch: expected {expected}, got {got}")]
    BadNonce { expected: u64, got: u64 },
    #[error("insufficient balance: have {have}, need {need}")]
    InsufficientBalance { have: u64, need: u64 },
    #[error("amount overflow")]
    Overflow,
    #[error("transaction already known")]
    DuplicateTransaction,
    #[error("mempool is full")]
    MempoolFull,
    #[error("sender already has {max} pending transactions")]
    SenderQueueFull { max: usize },
    #[error("nonce {got} is more than {max_ahead} ahead of the account nonce {expected}")]
    NonceTooFar {
        expected: u64,
        got: u64,
        max_ahead: u64,
    },
    #[error("fee {fee} is below the floor {floor}")]
    FeeTooLow { fee: u64, floor: u64 },
    #[error("unexpected height: expected {expected}, got {got}")]
    BadHeight { expected: u64, got: u64 },
    #[error("parent hash does not match the chain tip")]
    BadParent,
    #[error("block slot {slot} does not match its timestamp or is not after its parent's slot")]
    BadSlot { slot: u64 },
    #[error("parent block is unknown")]
    UnknownParent,
    #[error("transaction root does not match the block body")]
    BadTxRoot,
    #[error("governance root does not match the block body")]
    BadGovRoot,
    #[error("{0} is not a validator")]
    NotValidator(String),
    #[error("vote expired at height {expires_at}, block is at {height}")]
    VoteExpired { expires_at: u64, height: u64 },
    #[error("vote stays live longer than {max} blocks")]
    VoteTtlTooLong { max: u64 },
    #[error("same voter voted twice for one action in a block")]
    DuplicateVote,
    #[error("block holds {got} votes, the limit is {max}")]
    TooManyVotes { got: usize, max: usize },
    #[error("vote already known")]
    DuplicateVoteInPool,
    #[error("slot length must be above zero")]
    ZeroSlot,
    #[error("block proposed by {got}, but height belongs to {expected}")]
    WrongProposer { expected: String, got: String },
    #[error("validator set must not be empty")]
    EmptyValidatorSet,
    #[error("unknown validator {0}")]
    UnknownValidator(String),
    #[error("validator {0} is already in the set")]
    DuplicateValidator(String),
    #[error("block holds {got} transactions, the limit is {max}")]
    BlockTooLarge { got: usize, max: usize },
    #[error("governance rule: {0}")]
    GovRuleViolated(String),
    #[error("invalid genesis: {0}")]
    InvalidGenesis(String),
}
