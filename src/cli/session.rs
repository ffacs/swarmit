//! Persistent NDJSON CLI session for low-latency MCP and script integration.
//! Reuses authenticated SSH+gRPC channels across tool calls while isolating
//! per-request stdout and stdin via Tokio task-local storage.
use std::{
    cell::RefCell,
    collections::HashMap,
    io::{self, BufRead, Write},
};

use anyhow::Result;
use serde::Deserialize;
use serde_json::Value;
use tokio::{sync::mpsc, task::JoinHandle};

tokio::task_local! {
    static SESSION_STDOUT: RefCell<Vec<u8>>;
    static SESSION_STDIN: Vec<u8>;
}

pub(super) fn is_active() -> bool {
    SESSION_STDOUT.try_with(|_| ()).is_ok()
}

pub(super) fn with_stdout(render: impl FnOnce(&mut dyn Write) -> Result<()>) -> Result<()> {
    let mut render = Some(render);
    match SESSION_STDOUT.try_with(|buf| {
        let mut guard = buf.borrow_mut();
        render.take().expect("render once")(&mut *guard)
    }) {
        Ok(result) => result,
        Err(_) => {
            let mut out = io::stdout().lock();
            render.take().expect("render once")(&mut out)?;
            out.flush()?;
            Ok(())
        }
    }
}

pub(super) fn stdin_override() -> Option<Vec<u8>> {
    SESSION_STDIN.try_with(Clone::clone).ok()
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Frame {
    Cancel {
        cancel: Value,
    },
    Exec {
        id: Value,
        argv: Vec<String>,
        #[serde(default)]
        stdin: Option<String>,
    },
}

fn id_key(id: &Value) -> String {
    serde_json::to_string(id).unwrap_or_default()
}

pub async fn run() -> Result<()> {
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let writer = tokio::task::spawn_blocking(move || {
        let mut out = io::stdout().lock();
        let _ = writeln!(out, "{{\"ready\":true}}");
        let _ = out.flush();
        while let Some(line) = rx.blocking_recv() {
            if writeln!(out, "{line}").is_err() || out.flush().is_err() {
                break;
            }
        }
    });

    let (in_tx, mut in_rx) = mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        let stdin = io::stdin();
        for line in stdin.lock().lines() {
            match line {
                Ok(line) => {
                    if in_tx.send(line).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });
    let mut in_flight: HashMap<String, JoinHandle<()>> = HashMap::new();

    while let Some(line) = in_rx.recv().await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        in_flight.retain(|_, handle| !handle.is_finished());
        match serde_json::from_str::<Frame>(trimmed) {
            Ok(Frame::Cancel { cancel }) => {
                if let Some(handle) = in_flight.remove(&id_key(&cancel)) {
                    handle.abort();
                }
            }
            Ok(Frame::Exec { id, argv, stdin }) => {
                let key = id_key(&id);
                let tx = tx.clone();
                let stdin_bytes = stdin.unwrap_or_default().into_bytes();
                let handle = tokio::spawn(async move {
                    let (exit_code, stdout, stderr) = SESSION_STDOUT
                        .scope(RefCell::new(Vec::new()), async {
                            SESSION_STDIN
                                .scope(stdin_bytes, async {
                                    let (code, stderr) = super::execute_session_argv(&argv).await;
                                    let stdout = SESSION_STDOUT.with(|buf| {
                                        String::from_utf8_lossy(&buf.borrow()).into_owned()
                                    });
                                    (code, stdout, stderr)
                                })
                                .await
                        })
                        .await;
                    let reply = serde_json::json!({
                        "id": id,
                        "exit_code": exit_code,
                        "stdout": stdout,
                        "stderr": stderr,
                    });
                    let _ = tx.send(reply.to_string());
                });
                if let Some(prev) = in_flight.insert(key, handle) {
                    prev.abort();
                }
            }
            Err(error) => {
                let reply = serde_json::json!({
                    "id": Value::Null,
                    "exit_code": 2,
                    "stdout": "",
                    "stderr": format!("invalid session frame: {error}"),
                });
                let _ = tx.send(reply.to_string());
            }
        }
    }

    for (_, handle) in in_flight.drain() {
        let _ = handle.await;
    }
    drop(tx);
    let _ = writer.await;
    Ok(())
}
