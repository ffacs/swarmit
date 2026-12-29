#![allow(dead_code)]
use std::{fs, path::Path, process::Output, time::Duration};
use tokio::process::Command;

pub fn app(dir: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_swarmit"));
    cmd.current_dir(dir).kill_on_drop(true);
    for key in [
        "SWARMIT_TOKEN_FILE",
        "SWARMIT_PROJECT",
        "SWARMIT_MASTER",
        "SWARMIT_CA_CERT",
        "SWARMIT_RESPONSE_BYTES",
    ] {
        cmd.env_remove(key);
    }
    cmd
}

pub fn client(dir: &Path, endpoint: &str, caller: &str) -> Command {
    let token = dir.join(format!("{caller}.swarmit-token"));
    fs::write(&token, format!("test-{caller}\n")).unwrap();
    let mut cmd = app(dir);
    cmd.env("SWARMIT_MASTER", endpoint)
        .env("SWARMIT_TOKEN_FILE", token)
        .env("SWARMIT_PROJECT", "survey");
    cmd
}

pub async fn output(cmd: &mut Command) -> Output {
    tokio::time::timeout(Duration::from_secs(15), cmd.output())
        .await
        .unwrap()
        .unwrap()
}

pub async fn success(cmd: &mut Command) -> String {
    let result = output(cmd).await;
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(result.stderr.is_empty());
    String::from_utf8(result.stdout).unwrap()
}

pub async fn json(cmd: &mut Command) -> serde_json::Value {
    serde_json::from_str(&success(cmd.arg("--json")).await).unwrap()
}

pub async fn failure(cmd: &mut Command, code: &str) -> String {
    let result = output(cmd).await;
    assert!(!result.status.success());
    assert!(result.stdout.is_empty());
    let err = String::from_utf8(result.stderr).unwrap();
    assert!(err.contains(code), "{err:?}");
    err
}
