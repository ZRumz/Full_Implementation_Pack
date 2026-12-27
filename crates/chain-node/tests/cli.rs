//! The node binary refuses unsafe key setups before it touches the network.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_agentnet-node");

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("agentnet-cli-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn keygen(dir: &Path, names: &[&str]) -> String {
    let out = Command::new(BIN)
        .args(["keygen", "--out"])
        .arg(dir)
        .args(["--validators-file", "validators.txt"])
        .args(names)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn run(args: &[&str]) -> Output {
    Command::new(BIN)
        .args(args)
        .args(["--listen", "127.0.0.1:0", "--metrics-every", "0"])
        .env("RUST_LOG", "error")
        .output()
        .unwrap()
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[test]
fn keygen_writes_private_key_files_and_a_validators_file() {
    let dir = temp_dir("keygen");
    let printed = keygen(&dir, &["v0", "v1"]);
    let listed = std::fs::read_to_string(dir.join("validators.txt")).unwrap();
    assert_eq!(printed, listed);
    assert_eq!(listed.lines().count(), 2);
    assert!(listed.starts_with("v0 "));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dir.join("v0.key"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    // a second run never replaces a key
    let again = Command::new(BIN)
        .args(["keygen", "--out"])
        .arg(&dir)
        .arg("v0")
        .output()
        .unwrap();
    assert!(!again.status.success());
}

#[test]
fn label_flags_are_gone() {
    let o = run(&["--validators", "v0,v1,v2", "--key", "v0"]);
    assert!(!o.status.success());
    assert!(stderr(&o).contains("unexpected argument"), "{}", stderr(&o));
}

#[test]
fn a_validators_file_is_required() {
    let o = run(&[]);
    assert!(!o.status.success());
    assert!(
        stderr(&o).contains("--validators-file is required"),
        "{}",
        stderr(&o)
    );
}

#[cfg(unix)]
#[test]
fn a_key_file_others_can_read_is_refused() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("loose");
    keygen(&dir, &["v0"]);
    let key = dir.join("v0.key");
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o644)).unwrap();
    let vals = dir.join("validators.txt");
    let o = run(&[
        "--validators-file",
        vals.to_str().unwrap(),
        "--key-file",
        key.to_str().unwrap(),
    ]);
    assert!(!o.status.success());
    assert!(
        stderr(&o).contains("must not be accessible"),
        "{}",
        stderr(&o)
    );
}

#[test]
fn a_key_outside_the_validators_file_is_refused() {
    let dir = temp_dir("outsider");
    keygen(&dir, &["v0"]);
    let other = temp_dir("outsider-key");
    keygen(&other, &["eve"]);
    let o = run(&[
        "--validators-file",
        dir.join("validators.txt").to_str().unwrap(),
        "--key-file",
        other.join("eve.key").to_str().unwrap(),
    ]);
    assert!(!o.status.success());
    assert!(
        stderr(&o).contains("not in the validators file"),
        "{}",
        stderr(&o)
    );
}

#[test]
fn a_validator_with_good_files_starts() {
    let dir = temp_dir("good");
    keygen(&dir, &["v0"]);
    let mut child = Command::new(BIN)
        .args([
            "--listen",
            "127.0.0.1:0",
            "--metrics-every",
            "0",
            "--validators-file",
        ])
        .arg(dir.join("validators.txt"))
        .arg("--key-file")
        .arg(dir.join("v0.key"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(800));
    assert!(child.try_wait().unwrap().is_none(), "node exited early");
    child.kill().unwrap();
    let _ = child.wait();
}

#[test]
fn approve_prints_a_signed_approval() {
    let dir = temp_dir("approve");
    let printed = keygen(&dir, &["alice"]);
    let addr = printed.split_whitespace().nth(1).unwrap().to_string();
    let out = Command::new(BIN)
        .args(["approve", "--key-file"])
        .arg(dir.join("alice.key"))
        .args([
            "--genesis",
            &"00".repeat(32),
            "--expires-at",
            "40",
            "--action",
        ])
        .arg(format!(
            r#"{{"kind":"remove_validator","address":"{addr}"}}"#
        ))
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(json["approver"], addr);
    assert_eq!(json["expires_at"], 40);
    assert_eq!(json["signature"].as_str().unwrap().len(), 128);
}

#[test]
fn dag_without_a_data_dir_does_not_start() {
    let dir = temp_dir("dag-no-dir");
    keygen(&dir, &["v0"]);
    let vals = dir.join("validators.txt");
    let key = dir.join("v0.key");
    let o = run(&[
        "--validators-file",
        vals.to_str().unwrap(),
        "--key-file",
        key.to_str().unwrap(),
        "--dag",
        "--dag-listen",
        "127.0.0.1:0",
    ]);
    assert!(!o.status.success(), "a node ran --dag without --data-dir");
    assert!(
        stderr(&o).contains("--dag needs --data-dir"),
        "{}",
        stderr(&o)
    );
}
