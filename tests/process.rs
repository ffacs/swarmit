#![cfg(unix)]

use std::{fs, path::Path, time::Duration};
use swarmit::process::{Process, ProcessError};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

fn sh(script: &str) -> Process {
    Process {
        program: "/bin/sh".into(),
        args: vec!["-c".into(), script.into(), "agent".into()],
        env: vec![],
        env_prefixes: vec![],
        inherit_common_env: false,
        timeout_ms: Some(5_000),
        max_output_bytes: 1024 * 1024,
    }
}

#[test]
fn an_omitted_timeout_stays_distinct_from_an_explicit_limit() {
    let default: Process = serde_json::from_str(r#"{"program":"worker"}"#).unwrap();
    assert_eq!(default.timeout_ms, None);
    assert!(
        serde_json::to_value(default)
            .unwrap()
            .get("timeout_ms")
            .is_none()
    );
    let configured: Process =
        serde_json::from_str(r#"{"program":"worker","timeout_ms":1800000}"#).unwrap();
    assert_eq!(configured.timeout_ms, Some(1_800_000));
}

#[tokio::test]
async fn env_prefixes_and_inherit_common_env_forward_only_matching_variables() {
    let dir = tempfile::tempdir().unwrap();
    let mut proc = sh(r#"printf '%s|%s' "${HOME:-}" "${SWARMIT_TEST_PREFIX_VAL:-}""#);
    // By default HOME is stripped by env_clear().
    let isolated = proc
        .run(vec![], dir.path(), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(isolated, b"|");

    // With inherit_common_env=true, HOME is forwarded when present in the launcher env.
    proc.inherit_common_env = true;
    proc.env_prefixes = vec!["SWARMIT_TEST_PREFIX_".into()];
    let out = proc
        .run(vec![], dir.path(), &CancellationToken::new())
        .await
        .unwrap();
    let expected_home = std::env::var("HOME").unwrap_or_default();
    assert_eq!(String::from_utf8(out).unwrap(), format!("{expected_home}|"));

    // Invalid empty or '=' prefix fails validation.
    proc.env_prefixes = vec!["BAD=PREFIX".into()];
    assert!(matches!(proc.validate(), Err(ProcessError::Configuration)));
    assert!(serde_json::from_str::<Process>(r#"{"program":"worker","timeout_ms":null}"#).is_err());
}

async fn pid(path: &Path) -> i32 {
    timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(text) = fs::read_to_string(path.join("pid"))
                && let Ok(pid) = text.trim().parse::<i32>()
            {
                return pid;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("agent reported its pid")
}

fn reaped(pid: i32) -> bool {
    assert!(pid > 0);
    // SAFETY: signal 0 checks existence without sending a signal.
    unsafe {
        libc::kill(pid, 0) == -1
            && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    }
}

#[tokio::test]
async fn exchanges_both_full_pipes_and_uses_the_supplied_directory_and_literal_arguments() {
    let dir = tempfile::tempdir().unwrap();
    let cancel = CancellationToken::new();
    let mut command = sh(r#"printf '%s' "$1" > message
        head -c 262144 /dev/zero
        cat"#);
    command.args.push("literal $PATH ; *".into());
    let data = vec![b'x'; 512 * 1024];
    let reply = command
        .run(data.clone(), dir.path(), &cancel)
        .await
        .unwrap();
    assert_eq!(reply.len(), data.len() + 262144);
    assert_eq!(&reply[262144..], &data);
    assert_eq!(
        fs::read_to_string(dir.path().join("message")).unwrap(),
        "literal $PATH ; *"
    );
    assert!(!cancel.is_cancelled());
}

#[tokio::test]
async fn every_call_gets_a_fresh_environment_and_exit_errors_are_not_successes() {
    let dir = tempfile::tempdir().unwrap();
    let cancel = CancellationToken::new();
    let script = sh(r#"cat >/dev/null
        test -z "$HOME" || exit 7
        echo $$"#);
    let first = script.run(vec![], dir.path(), &cancel).await.unwrap();
    let second = script.run(vec![], dir.path(), &cancel).await.unwrap();
    assert_ne!(first, second);
    let invalid = sh("printf valid-output; exit 17");
    assert!(
        matches!(invalid.run(vec![],dir.path(),&cancel).await,Err(ProcessError::Exit(status)) if status.code()==Some(17))
    );
    let mut bad = sh("echo started > started");
    bad.env = vec!["invalid=value".into()];
    assert!(matches!(
        bad.run(vec![], dir.path(), &cancel).await,
        Err(ProcessError::Configuration)
    ));
    assert!(!dir.path().join("started").exists());
}

#[tokio::test]
async fn explicit_cancellation_reaps_the_child_and_stops_group_helpers() {
    let dir = tempfile::tempdir().unwrap();
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    let path = dir.path().to_owned();
    let run = tokio::spawn(async move {
        sh("(sleep 0.3; echo leaked > survived) & echo $$ > pid; wait")
            .run(vec![], &path, &token)
            .await
    });
    let child = pid(dir.path()).await;
    cancel.cancel();
    assert!(matches!(run.await.unwrap(), Err(ProcessError::Cancelled)));
    assert!(reaped(child));
    sleep(Duration::from_millis(400)).await;
    assert!(!dir.path().join("survived").exists());
    assert!(matches!(
        sh("touch new").run(vec![], dir.path(), &cancel).await,
        Err(ProcessError::Cancelled)
    ));
    assert!(!dir.path().join("new").exists());
}

#[tokio::test]
async fn dropping_the_caller_future_cannot_leave_a_process_running() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    let run = tokio::spawn(async move {
        sh("echo $$ > pid; exec sleep 10")
            .run(vec![], &path, &CancellationToken::new())
            .await
    });
    let child = pid(dir.path()).await;
    run.abort();
    assert!(run.await.unwrap_err().is_cancelled());
    timeout(Duration::from_secs(2), async {
        while !reaped(child) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("supervisor reaped the agent");
}

#[tokio::test]
async fn timeout_and_output_overflow_terminate_before_returning() {
    let cancel = CancellationToken::new();
    for overflow in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut process = sh("echo $$ > pid; printf 12345; exec sleep 10");
        process.max_output_bytes = if overflow { 4 } else { 5 };
        process.timeout_ms = Some(500);
        let result = process.run(vec![], dir.path(), &cancel).await;
        if overflow {
            assert!(matches!(result, Err(ProcessError::TooLarge)));
        } else {
            assert!(matches!(result, Err(ProcessError::Timeout)));
        }
        // Under load the deadline can pass before the shell even starts.
        if overflow || dir.path().join("pid").exists() {
            assert!(reaped(pid(dir.path()).await));
        }
    }
    let mut exact = sh("printf 12345");
    exact.max_output_bytes = 5;
    assert_eq!(
        exact.run(vec![], Path::new("."), &cancel).await.unwrap(),
        b"12345"
    );
}

#[tokio::test]
async fn early_exit_preserves_status_output_and_limits_with_a_full_stdin_pipe() {
    let dir = tempfile::tempdir().unwrap();
    let token = CancellationToken::new();
    let data = vec![b'x'; 1024 * 1024];
    let early = sh("printf 'ok'");
    assert_eq!(
        early.run(data.clone(), dir.path(), &token).await.unwrap(),
        b"ok"
    );
    assert!(
        matches!(sh("exit 17").run(data.clone(),dir.path(),&token).await,
        Err(ProcessError::Exit(status)) if status.code()==Some(17))
    );
    let mut limited = sh("printf 'too long'");
    limited.max_output_bytes = 2;
    assert!(matches!(
        limited.run(data, dir.path(), &token).await,
        Err(ProcessError::TooLarge)
    ));
}

#[tokio::test]
async fn group_helpers_stop_on_success_or_error_with_or_without_inherited_pipes() {
    let dir = tempfile::tempdir().unwrap();
    let token = CancellationToken::new();
    for (exit, redirects) in [
        (0, ""),
        (17, ""),
        (0, "</dev/null >/dev/null"),
        (17, "</dev/null >/dev/null"),
    ] {
        let script =
            format!("(sleep 0.4; echo leaked > survived) {redirects} & printf ok; exit {exit}");
        let reply = sh(&script).run(vec![], dir.path(), &token).await;
        if exit == 0 {
            assert_eq!(reply.unwrap(), b"ok");
        } else {
            assert!(matches!(reply,Err(ProcessError::Exit(status)) if status.code()==Some(exit)));
        }
    }
    sleep(Duration::from_millis(500)).await;
    assert!(!dir.path().join("survived").exists());
}

#[tokio::test]
async fn configuration_is_checked_and_named_environment_is_forwarded() {
    let mut command = sh(r#"test -n "$PATH" && test -n "$HOME" && test -z "$USER" && printf ok"#);
    command.env.push("HOME".into());
    if std::env::var_os("HOME").is_some() {
        assert_eq!(
            command
                .run(vec![], Path::new("."), &CancellationToken::new())
                .await
                .unwrap(),
            b"ok"
        );
    }
    command.timeout_ms = Some(u64::MAX);
    assert!(matches!(
        command.validate(),
        Err(ProcessError::Configuration)
    ));
}

#[test]
fn cancellation_and_deadline_can_remove_a_queued_launch() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let hold = tokio::task::spawn_blocking(move || {
            let _ = blocked.recv();
        });
        for cancel in [true, false] {
            let token = CancellationToken::new();
            let mut process = sh("touch started");
            if cancel {
                token.cancel();
            } else {
                process.timeout_ms = Some(20);
            }
            let result = timeout(
                Duration::from_secs(1),
                process.run(vec![], dir.path(), &token),
            )
            .await
            .expect("queued agent can be cancelled");
            if cancel {
                assert!(matches!(result, Err(ProcessError::Cancelled)));
            } else {
                assert!(matches!(result, Err(ProcessError::Timeout)));
            }
        }
        release.send(()).unwrap();
        hold.await.unwrap();
    });
    drop(runtime);
    assert!(!dir.path().join("started").exists());
}

#[tokio::test]
async fn cancellation_sends_sigterm_for_cleanup_and_escalates_to_sigkill_if_ignored() {
    // Cooperative trap receives SIGTERM and runs cleanup before exiting.
    let dir = tempfile::tempdir().unwrap();
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    let path = dir.path().to_owned();
    let run = tokio::spawn(async move {
        sh(r#"trap 'echo cleaned > cleaned; exit 0' TERM; echo $$ > pid; while true; do sleep 0.05; done"#)
            .run(vec![], &path, &token)
            .await
    });
    let child = pid(dir.path()).await;
    cancel.cancel();
    assert!(matches!(run.await.unwrap(), Err(ProcessError::Cancelled)));
    assert!(reaped(child));
    assert_eq!(
        fs::read_to_string(dir.path().join("cleaned"))
            .unwrap()
            .trim(),
        "cleaned"
    );

    // Stubborn process ignoring SIGTERM is escalated to SIGKILL within the grace period.
    let dir2 = tempfile::tempdir().unwrap();
    let cancel2 = CancellationToken::new();
    let token2 = cancel2.clone();
    let path2 = dir2.path().to_owned();
    let run2 = tokio::spawn(async move {
        sh(r#"trap '' TERM; echo $$ > pid; while true; do sleep 0.05; done"#)
            .run(vec![], &path2, &token2)
            .await
    });
    let child2 = pid(dir2.path()).await;
    cancel2.cancel();
    assert!(matches!(
        timeout(Duration::from_secs(4), run2)
            .await
            .expect("escalated to SIGKILL")
            .unwrap(),
        Err(ProcessError::Cancelled)
    ));
    assert!(reaped(child2));
}

#[tokio::test]
async fn heavy_stderr_output_never_deadlocks_pipes() {
    let dir = tempfile::tempdir().unwrap();
    let cancel = CancellationToken::new();
    // Write 256 KiB (> OS pipe buffer) to stderr while emitting valid stdout.
    let cmd = sh("head -c 262144 /dev/zero | tr '\\0' 'e' >&2; printf ok");
    let out = cmd.run(vec![], dir.path(), &cancel).await.unwrap();
    assert_eq!(out, b"ok");
}
