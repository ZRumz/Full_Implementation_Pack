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
    #[error("fee {fee} is below the floor {floor}")]
    FeeTooLow { fee: u64, floor: u64 },
    #[error("unexpected height: expected {expected}, got {got}")]
    BadHeight { expected: u64, got: u64 },
    #[error("parent hash does not match the chain tip")]
    BadParent,
    #[error("block timestamp is not after its parent")]
    BadTimestamp,
    #[error("block at {got} ms comes before the slot opens at {earliest} ms")]
    TooEarly { earliest: u64, got: u64 },
    #[error("block does not win over the current tip")]
    NotPreferred,
    #[error("transaction root does not match the block body")]
    BadTxRoot,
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
}
