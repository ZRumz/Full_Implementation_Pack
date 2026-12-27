use std::fmt;

use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::error::{ChainError, Result};

/// SHA-256 digest.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct Hash(pub [u8; 32]);

impl Hash {
    pub const ZERO: Hash = Hash([0u8; 32]);

    pub fn digest(data: &[u8]) -> Self {
        let out = Sha256::digest(data);
        let mut bytes = [0u8; 32];
        bytes.copy_from_slice(&out);
        Hash(bytes)
    }

    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }

    pub fn from_hex(s: &str) -> Result<Self> {
        Ok(Hash(decode32(s)?))
    }
}

/// An account address: the raw ed25519 public key.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Address(pub [u8; 32]);

impl Address {
    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }

    pub fn from_hex(s: &str) -> Result<Self> {
        let bytes = decode32(s)?;
        VerifyingKey::from_bytes(&bytes).map_err(|_| ChainError::InvalidPublicKey)?;
        Ok(Address(bytes))
    }

    /// Verify `sig` over `msg` with this address's key.
    pub fn verify(&self, msg: &[u8], sig: &[u8]) -> Result<()> {
        let key = VerifyingKey::from_bytes(&self.0).map_err(|_| ChainError::InvalidPublicKey)?;
        let sig: [u8; 64] = sig.try_into().map_err(|_| ChainError::InvalidSignature)?;
        key.verify_strict(msg, &Signature::from_bytes(&sig))
            .map_err(|_| ChainError::InvalidSignature)
    }
}

fn decode32(s: &str) -> Result<[u8; 32]> {
    let raw = hex::decode(s).map_err(|e| ChainError::InvalidHex(e.to_string()))?;
    raw.try_into()
        .map_err(|_| ChainError::InvalidHex("expected 32 bytes".into()))
}

macro_rules! hex_serde {
    ($t:ty) => {
        impl fmt::Debug for $t {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({})", stringify!($t), &self.to_hex()[..12])
            }
        }
        impl fmt::Display for $t {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.to_hex())
            }
        }
        impl Serialize for $t {
            fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
                s.serialize_str(&self.to_hex())
            }
        }
        impl<'de> Deserialize<'de> for $t {
            fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
                let s = String::deserialize(d)?;
                <$t>::from_hex(&s).map_err(serde::de::Error::custom)
            }
        }
    };
}
hex_serde!(Hash);
hex_serde!(Address);

/// An ed25519 signing key. Seeds are 32 bytes; keep them out of logs.
#[derive(Clone)]
pub struct Keypair {
    signing: SigningKey,
}

impl Keypair {
    pub fn from_seed(seed: [u8; 32]) -> Self {
        Keypair {
            signing: SigningKey::from_bytes(&seed),
        }
    }

    /// Deterministic key for tests and local simulations. Never use on a
    /// real network: anyone can derive it from the label. Only built for
    /// tests and with the `insecure-labels` feature, so a release node
    /// cannot reach it.
    #[cfg(any(test, feature = "insecure-labels"))]
    pub fn insecure_from_label(label: &str) -> Self {
        Self::from_seed(Hash::digest(label.as_bytes()).0)
    }

    /// The 32-byte secret seed, for writing a key file. Never log it.
    pub fn seed(&self) -> [u8; 32] {
        self.signing.to_bytes()
    }

    pub fn address(&self) -> Address {
        Address(self.signing.verifying_key().to_bytes())
    }

    pub fn sign(&self, msg: &[u8]) -> Vec<u8> {
        self.signing.sign(msg).to_bytes().to_vec()
    }
}

impl fmt::Debug for Keypair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Keypair({:?})", self.address())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_and_verify_round_trip() {
        let kp = Keypair::insecure_from_label("alice");
        let sig = kp.sign(b"hello");
        assert!(kp.address().verify(b"hello", &sig).is_ok());
        assert_eq!(
            kp.address().verify(b"tampered", &sig),
            Err(ChainError::InvalidSignature)
        );
    }

    #[test]
    fn hex_round_trip() {
        let a = Keypair::insecure_from_label("bob").address();
        assert_eq!(Address::from_hex(&a.to_hex()).unwrap(), a);
        let h = Hash::digest(b"x");
        assert_eq!(Hash::from_hex(&h.to_hex()).unwrap(), h);
        assert!(Hash::from_hex("zz").is_err());
    }
}
