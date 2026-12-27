//! Validator keys and the validator list, read from files.
//!
//! A secret key file holds one ed25519 seed: either 32 raw bytes or 64 hex
//! characters (surrounding whitespace is ignored). On Unix the file must not
//! be readable or writable by group or others (mode `0600` or stricter), so a
//! key left world-readable stops the node instead of being used.
//!
//! A validators file lists public keys in schedule order, one per line, as
//! `HEX` or `NAME HEX`. Blank lines and lines starting with `#` are skipped.
//! Names only make other flags (such as `--dag-peer`) easier to read; they are
//! not part of the genesis.

use std::fs;
use std::io::Write;
use std::path::Path;

use anyhow::{bail, Context};
use chain_core::{Address, Keypair};

/// Read a secret key file, refusing one whose permissions are too loose.
pub fn read_key_file(path: &Path) -> anyhow::Result<Keypair> {
    check_permissions(path)?;
    let bytes =
        fs::read(path).with_context(|| format!("cannot read key file {}", path.display()))?;
    let seed = parse_seed(&bytes)
        .with_context(|| format!("key file {} is not a 32-byte ed25519 seed", path.display()))?;
    Ok(Keypair::from_seed(seed))
}

/// Read a small secret text file (such as the agent token), refusing one
/// whose permissions are too loose. Surrounding whitespace is dropped.
pub fn read_secret_text(path: &Path) -> anyhow::Result<String> {
    check_permissions(path)?;
    let text = fs::read_to_string(path)
        .with_context(|| format!("cannot read secret file {}", path.display()))?;
    Ok(text.trim().to_string())
}

fn parse_seed(bytes: &[u8]) -> anyhow::Result<[u8; 32]> {
    if bytes.len() == 32 {
        let mut seed = [0u8; 32];
        seed.copy_from_slice(bytes);
        return Ok(seed);
    }
    let text = std::str::from_utf8(bytes).context("neither 32 raw bytes nor hex text")?;
    let raw = hex::decode(text.trim()).context("not valid hex")?;
    raw.try_into()
        .map_err(|_| anyhow::anyhow!("hex seed must be 32 bytes (64 characters)"))
}

#[cfg(unix)]
fn check_permissions(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let meta =
        fs::metadata(path).with_context(|| format!("cannot read key file {}", path.display()))?;
    let mode = meta.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        bail!(
            "key file {} has mode {mode:03o}; it must not be accessible to group or others \
             (run: chmod 600 {})",
            path.display(),
            path.display()
        );
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_permissions(_path: &Path) -> anyhow::Result<()> {
    Ok(())
}

/// One entry of a validators file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamedValidator {
    pub name: Option<String>,
    pub address: Address,
}

/// Read a validators file (see the module docs for the format).
pub fn read_validators_file(path: &Path) -> anyhow::Result<Vec<NamedValidator>> {
    let text = fs::read_to_string(path)
        .with_context(|| format!("cannot read validators file {}", path.display()))?;
    parse_validators(&text).with_context(|| format!("in validators file {}", path.display()))
}

pub fn parse_validators(text: &str) -> anyhow::Result<Vec<NamedValidator>> {
    let mut out: Vec<NamedValidator> = Vec::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        let (name, hex) = match parts.as_slice() {
            [hex] => (None, *hex),
            [name, hex] => (Some(name.to_string()), *hex),
            _ => bail!("line {}: expected `HEX` or `NAME HEX`", i + 1),
        };
        let address = Address::from_hex(hex).map_err(|e| anyhow::anyhow!("line {}: {e}", i + 1))?;
        if out.iter().any(|v| v.address == address) {
            bail!("line {}: validator {address} is listed twice", i + 1);
        }
        if name.is_some() && out.iter().any(|v| v.name == name) {
            bail!(
                "line {}: name {} is used twice",
                i + 1,
                name.unwrap_or_default()
            );
        }
        out.push(NamedValidator { name, address });
    }
    if out.is_empty() {
        bail!("no validators listed");
    }
    Ok(out)
}

/// Resolve `who` (a name from the validators file, or a hex address) to an address.
pub fn resolve(validators: &[NamedValidator], who: &str) -> anyhow::Result<Address> {
    if let Some(v) = validators.iter().find(|v| v.name.as_deref() == Some(who)) {
        return Ok(v.address);
    }
    Address::from_hex(who)
        .map_err(|_| anyhow::anyhow!("{who} is neither a validator name nor a hex address"))
}

/// A fresh key from the operating system's random source.
pub fn generate() -> anyhow::Result<Keypair> {
    let mut seed = [0u8; 32];
    getrandom::fill(&mut seed).map_err(|e| anyhow::anyhow!("no random source: {e}"))?;
    Ok(Keypair::from_seed(seed))
}

/// Write `kp`'s seed as hex to `path`, created with mode `0600`. Refuses to
/// overwrite an existing file, so a key is never replaced by mistake.
pub fn write_key_file(path: &Path, kp: &Keypair) -> anyhow::Result<()> {
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(path)
        .with_context(|| format!("cannot create key file {} (does it exist?)", path.display()))?;
    writeln!(f, "{}", hex::encode(kp.seed()))?;
    f.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("agentnet-keys-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn key_file_round_trip_and_no_overwrite() {
        let dir = temp_dir("round");
        let path = dir.join("v0.key");
        let kp = generate().unwrap();
        write_key_file(&path, &kp).unwrap();
        assert_eq!(read_key_file(&path).unwrap().address(), kp.address());
        assert!(write_key_file(&path, &generate().unwrap()).is_err());
    }

    #[test]
    fn raw_32_byte_seed_is_accepted() {
        assert_eq!(parse_seed(&[7u8; 32]).unwrap(), [7u8; 32]);
        assert!(parse_seed(b"abcd").is_err());
        assert_eq!(
            parse_seed(format!("{}\n", "07".repeat(32)).as_bytes()).unwrap(),
            [7u8; 32]
        );
    }

    #[cfg(unix)]
    #[test]
    fn loose_permissions_are_refused() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp_dir("perm");
        let path = dir.join("v0.key");
        write_key_file(&path, &generate().unwrap()).unwrap();
        for mode in [0o644, 0o640, 0o604, 0o660] {
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            let err = read_key_file(&path).unwrap_err().to_string();
            assert!(err.contains("must not be accessible"), "{mode:o}: {err}");
        }
        fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
        assert!(read_key_file(&path).is_ok());
    }

    #[test]
    fn validators_file_format() {
        let a = generate().unwrap().address();
        let b = generate().unwrap().address();
        let text = format!("# schedule order\n\nv0 {a}\n{b}\n");
        let vals = parse_validators(&text).unwrap();
        assert_eq!(vals.len(), 2);
        assert_eq!(resolve(&vals, "v0").unwrap(), a);
        assert_eq!(resolve(&vals, &b.to_hex()).unwrap(), b);
        assert!(resolve(&vals, "v9").is_err());
        assert!(parse_validators(&format!("{a}\n{a}\n")).is_err());
        assert!(parse_validators(&format!("x {a}\nx {b}\n")).is_err());
        assert!(parse_validators("v0 nothex\n").is_err());
        assert!(parse_validators("# nothing\n").is_err());
    }
}
