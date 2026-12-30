#![allow(dead_code)]
use std::{fs, path::Path, process::Output, time::Duration};
use tokio::process::Command;

pub fn app(dir: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_swarmit"));
    cmd.current_dir(dir)
        .env("HOME", dir)
        .env("USERPROFILE", dir)
        .kill_on_drop(true);
    cmd
}

pub fn client(dir: &Path, endpoint: &str, caller: &str) -> Command {
    let home = dir.join(format!("home-{caller}"));
    let root = home.join(".swarmit");
    fs::create_dir_all(&root).unwrap();
    let identity = crate::support::identity(&root, caller);
    let config = serde_json::json!({
        "master":endpoint,"project":"survey","identity":identity,"host_key":crate::support::host_pin(dir)
    });
    fs::write(root.join("config.json"), config.to_string()).unwrap();
    let mut cmd = app(dir);
    cmd.env("HOME", &home).env("USERPROFILE", &home);
    cmd
}

pub fn slave_command(
    dir: &Path,
    endpoint: &str,
    caller: &str,
    mut config: serde_json::Value,
) -> Command {
    let base = dir.join("config");
    fs::create_dir_all(&base).unwrap();
    let identity = crate::support::identity(&base, caller);
    if let Some(fields) = config.as_object_mut() {
        fields.entry("master").or_insert_with(|| endpoint.into());
        fields.entry("project").or_insert_with(|| "survey".into());
        fields
            .entry("identity")
            .or_insert_with(|| serde_json::json!(identity));
        fields
            .entry("host_key")
            .or_insert_with(|| crate::support::host_pin(dir).into());
    }
    fs::write(base.join("slave.json"), config.to_string()).unwrap();
    let mut cmd = app(dir);
    cmd.args(["slave", "--config", "config/slave.json"]);
    cmd
}

pub async fn output(cmd: &mut Command) -> Output {
    tokio::time::timeout(Duration::from_secs(15), cmd.output())
        .await
        .unwrap()
        .unwrap()
}

/// Wait for the Slave's first idle poll, then stop it through its normal signal handler.
#[cfg(unix)]
pub async fn run_slave(cmd: &mut Command) -> Output {
    use std::process::Stdio;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

    tokio::time::timeout(Duration::from_secs(15), async {
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut logs = BufReader::new(child.stderr.take().unwrap());
        let mut stderr = Vec::new();
        loop {
            let start = stderr.len();
            let read = logs.read_until(b'\n', &mut stderr).await.unwrap();
            assert!(
                read > 0,
                "Slave exited early: {}",
                String::from_utf8_lossy(&stderr)
            );
            let event: serde_json::Value = serde_json::from_slice(&stderr[start..]).unwrap();
            if event["fields"]["message"] == "project complete" {
                break;
            }
        }
        // SAFETY: this is our unreaped child process.
        assert_eq!(
            unsafe { libc::kill(child.id().unwrap() as i32, libc::SIGTERM) },
            0
        );
        logs.read_to_end(&mut stderr).await.unwrap();
        let mut output = child.wait_with_output().await.unwrap();
        output.stderr = stderr;
        output
    })
    .await
    .expect("Slave should finish its tasks and respond to SIGTERM")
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
