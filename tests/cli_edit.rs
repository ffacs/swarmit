#[path = "common/cli.rs"]
mod cli;
mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/service.rs"]
mod support;

use cli::*;
use std::fs;
use swarmit::store::{Access, Artifact, ArtifactKind, Outcome, Store};

#[tokio::test]
async fn payloads_arrive_verbatim_and_only_explicit_grants_reach_the_claim() {
    let (master, _, writer, thread) = support::setup(|| {
        let mut s = Store::open(":memory:")?;
        s.configure_project(
            "survey",
            &[Artifact {
                id: "index".into(),
                kind: ArtifactKind::Git,
                revision: None,
                uri: None,
            }],
        )?;
        Ok(s)
    })
    .await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let owner = || client(dir.path(), &live.endpoint, "owner");
    let raw = br#"  {"x":9007199254740993, "scope":[{"id":"not-granted","access":"write"}]}
"#;
    let path = dir.path().join("task.json");
    fs::write(&path, raw).unwrap();
    let args = [
        "task",
        "add",
        "--request-id",
        "original",
        "--grant",
        r#"{"id":"index","access":"write","paths":["public"]}"#,
        "--grant",
        r#"{"id":"index","access":"read"}"#,
        "--payload-file",
    ];
    let receipt = json(owner().args(args).arg("task.json")).await;
    assert_eq!(receipt["status"], "PENDING");
    let id = receipt["task_id"].as_str().unwrap();
    let detail = success(owner().args(["task", "show", id, "--json"])).await;
    assert!(detail.contains(std::str::from_utf8(raw).unwrap()));
    let shown: serde_json::Value = serde_json::from_str(&detail).unwrap();
    assert_eq!(shown["payload"]["x"], 9007199254740993_u64);
    assert_eq!(
        shown["scope"],
        serde_json::json!([
            {"id":"index","access":"write","paths":["public"]},
            {"id":"index","access":"read","paths":[]}
        ])
    );
    let replay = json(
        owner()
            .args(args)
            .arg("-")
            .stdin(fs::File::open(&path).unwrap()),
    )
    .await;
    assert_eq!(receipt, replay);
    fs::write(&path, &raw[1..]).unwrap();
    failure(owner().args(args).arg("task.json"), "REQUEST_CONFLICT").await;
    let diagnostic = failure(
        owner().args([
            "task",
            "add",
            "--payload",
            "null",
            "--grant",
            r#"{"id":"index","access":"write"}"#,
            "--grant",
            r#"{"id":"index","access":"wrong"}"#,
        ]),
        "--grant #2",
    )
    .await;
    assert!(diagnostic.contains("read or write"));
    failure(
        owner().args(["task", "add", "--payload", "{"]),
        "INVALID_PAYLOAD",
    )
    .await;
    failure(
        owner().args([
            "task",
            "add",
            "--payload",
            "null",
            "--grant",
            r#"["index","write"]"#,
        ]),
        "JSON object",
    )
    .await;
    failure(
        owner().args([
            "task",
            "add",
            "--payload",
            "null",
            "--grant",
            r#"{"id":"index","access":"read","paths":["../secret"]}"#,
        ]),
        "INVALID_SCOPE",
    )
    .await;
    let task = writer
        .call(|s| Ok(common::claim(s, "worker", "claim")))
        .await
        .unwrap();
    assert_eq!(task.binding.task_id, id);
    assert_eq!(task.payload, raw);
    assert_eq!(task.scope.len(), 2);
    assert_eq!(task.scope[0].id, "index");
    assert_eq!(task.scope[0].access, Access::Write);
    assert_eq!(task.scope[0].paths, ["public"]);
    assert_eq!(task.scope[1].access, Access::Read);
    assert!(task.scope[1].paths.is_empty());
    let no = failure(owner().args(["task", "delete", id]), "NOT_DELETABLE").await;
    assert!(no.contains("RUNNING"));
    writer
        .call(move |s| {
            s.deliver_with(
                common::slave("worker", "failed"),
                &task.binding,
                &Outcome::Failure {
                    reason: "stopped".into(),
                    help_request: Some("Can this be retired?".into()),
                },
                &swarmit::store::DeliveryExtras {
                    snapshot_id: Some(task.snapshot_id),
                    ..Default::default()
                },
            )
        })
        .await
        .unwrap();
    failure(owner().args(["task", "delete", id]), "STALE_FAILURE").await;
    failure(
        owner().args(["task", "delete", id, "--expected-node-version", "1"]),
        "STALE_FAILURE",
    )
    .await;
    let args = [
        "task",
        "delete",
        id,
        "--expected-node-version",
        "3",
        "--request-id",
        "retire",
    ];
    let deleted = json(owner().args(args)).await;
    assert_eq!(deleted["status"], "DELETED");
    assert_eq!(json(owner().args(args)).await, deleted);
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn inline_negative_json_retains_exponents_and_whitespace() {
    let (master, _, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    for (i, value) in ["-1e-3", "-1E+4", "-1 ", "-0", "-0.00e+03\r\n"]
        .into_iter()
        .enumerate()
    {
        let created = json(client(dir.path(), &live.endpoint, "owner").args([
            "task",
            "add",
            "--payload",
            value,
        ]))
        .await;
        let holder = format!("worker-{i}");
        let task = writer
            .call(move |s| Ok(common::claim(s, &holder, "one")))
            .await
            .unwrap();
        assert_eq!(task.binding.task_id, created["task_id"]);
        assert_eq!(task.payload, value.as_bytes());
    }
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn deletion_refusals_preserve_all_dependents_and_original_receipts() {
    let (master, _, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let owner = || client(dir.path(), &live.endpoint, "owner");
    let add = ["task", "add", "--payload", "null"];
    failure(
        client(dir.path(), &live.endpoint, "member").args(add),
        "PermissionDenied",
    )
    .await;
    let root = json(owner().args(add)).await;
    let root = root["task_id"].as_str().unwrap();
    let mut children = vec![];
    for payload in ["-1", "false"] {
        let added =
            json(owner().args(["task", "add", "--payload", payload, "--depends-on", root])).await;
        children.push(added["task_id"].as_str().unwrap().to_owned());
    }
    children.sort();
    let joined =
        json(
            owner()
                .args(add)
                .args(["--depends-on", &children[0], "--depends-on", &children[1]]),
        )
        .await;
    let joined = joined["task_id"].as_str().unwrap();
    let graph = writer
        .call(|s| s.project_status(common::admin("graph")))
        .await
        .unwrap();
    let mut deps = graph
        .tasks
        .into_iter()
        .find(|t| t.task_id == joined)
        .unwrap()
        .depends_on;
    deps.sort();
    assert_eq!(deps, children);
    success(owner().args(["task", "delete", joined])).await;
    let stale = [
        "task",
        "delete",
        root,
        "--expected-node-version",
        "999",
        "--request-id",
        "stale",
    ];
    let err = failure(owner().args(stale), "STALE_NODE").await;
    assert!(err.contains("PENDING") && children.iter().all(|child| err.contains(child)));
    let refusal = output(owner().args(stale).arg("--json")).await;
    assert!(!refusal.status.success());
    let data: serde_json::Value = serde_json::from_slice(&refusal.stdout).unwrap();
    assert_eq!(
        data["refusal"],
        serde_json::json!({"code":"STALE_NODE","task_state":"PENDING","related_task_ids":children})
    );
    let blocked = ["task", "delete", root, "--request-id", "denied"];
    let err = failure(owner().args(blocked), "HAS_DEPENDENTS").await;
    for id in &children {
        assert!(err.contains(id));
    }
    let rejection = output(owner().args(blocked).arg("--json")).await;
    assert!(!rejection.status.success());
    let data: serde_json::Value = serde_json::from_slice(&rejection.stdout).unwrap();
    assert_eq!(data["refusal"]["code"], "HAS_DEPENDENTS");
    assert_eq!(
        data["refusal"]["related_task_ids"],
        serde_json::json!(children)
    );
    for id in &children {
        assert_eq!(
            success(owner().args(["task", "delete", id])).await,
            format!("{id}  DELETED\n")
        );
    }
    assert_eq!(failure(owner().args(blocked), "HAS_DEPENDENTS").await, err);
    failure(
        owner().args(["task", "delete", root, "--expected-node-version", "999"]),
        "STALE_NODE",
    )
    .await;
    assert_eq!(
        success(owner().args(["task", "delete", root])).await,
        format!("{root}  DELETED\n")
    );
    let done = writer
        .call(|s| s.project_status(common::admin("now")))
        .await
        .unwrap();
    assert!(done.project_complete);
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[test]
fn exactly_one_payload_source_is_required() {
    for args in [
        vec![],
        vec!["--payload", "null", "--payload-file", "task.json"],
    ] {
        let result = std::process::Command::new(env!("CARGO_BIN_EXE_swarmit"))
            .args([
                "task",
                "add",
                "--token-file",
                "unused",
                "--project",
                "survey",
            ])
            .args(args)
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(2));
        assert!(result.stdout.is_empty());
        assert!(
            String::from_utf8(result.stderr)
                .unwrap()
                .contains("--payload")
        );
    }
}

#[tokio::test]
async fn enforce_both_input_and_encoded_request_limits_before_transmission() {
    let dir = tempfile::tempdir().unwrap();
    let file = fs::File::create(dir.path().join("large")).unwrap();
    let limit = swarmit::service::MAX_REQUEST_BYTES as u64;
    for (bytes, message) in [(limit, "request exceeds"), (limit + 1, "payload exceeds")] {
        file.set_len(bytes).unwrap();
        failure(
            client(dir.path(), "http://127.0.0.1:1", "owner").args([
                "task",
                "add",
                "--payload-file",
                "large",
            ]),
            message,
        )
        .await;
    }
}

#[tokio::test]
async fn cancel_task_ends_running_lease_and_marks_task_failed_for_rebuild() {
    let (master, _, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let owner = || client(dir.path(), &live.endpoint, "owner");

    let (root, child) = writer
        .call(|s| {
            let root = common::add(s, "root", b"{\"step\":1}", &[]);
            let child = common::add(s, "child", b"{\"step\":2}", &[&root]);
            Ok((root, child))
        })
        .await
        .unwrap();

    // Cannot cancel a PENDING task (also verifies structured JSON error on stderr with --json)
    failure(owner().args(["task", "cancel", &root]), "NOT_RUNNING").await;
    let cancel_json_err = output(owner().args([
        "task",
        "cancel",
        &root,
        "--request-id",
        "bad-cancel",
        "--json",
    ]))
    .await;
    assert!(!cancel_json_err.status.success());
    let parsed_err: serde_json::Value = serde_json::from_slice(&cancel_json_err.stderr).unwrap();
    assert_eq!(parsed_err["error"]["code"], "NOT_RUNNING");
    assert_eq!(parsed_err["error"]["request_id"], "bad-cancel");
    assert_eq!(parsed_err["error"]["retryable"], false);
    assert_eq!(parsed_err["error"]["replay_same_request_id"], false);

    // Claim the task so it becomes RUNNING
    let claimed = writer
        .call(|s| Ok(common::claim(s, "worker", "c1")))
        .await
        .unwrap();
    assert_eq!(claimed.binding.task_id, root);

    // Non-admin cannot cancel
    failure(
        client(dir.path(), &live.endpoint, "member").args(["task", "cancel", &root]),
        "PermissionDenied",
    )
    .await;

    // Blank reason rejected
    failure(
        owner().args(["task", "cancel", &root, "--reason", "   "]),
        "INVALID_FAILURE",
    )
    .await;

    // Admin cancels with reason; replaying same request-id returns same receipt
    let cancel_args = [
        "task",
        "cancel",
        &root,
        "--reason",
        "superseded by user",
        "--request-id",
        "cancel-1",
    ];
    let cancelled = json(owner().args(cancel_args)).await;
    assert_eq!(cancelled["task_id"], root);
    assert_eq!(cancelled["status"], "FAILED");
    assert_eq!(cancelled["node_version"], 3);
    assert_eq!(json(owner().args(cancel_args)).await, cancelled);

    // Original Slave lease is immediately revoked
    let renew_err = writer
        .call({
            let binding = claimed.binding.clone();
            move |s| s.renew_lease(common::slave("worker", "r1"), &binding)
        })
        .await
        .unwrap_err();
    assert!(matches!(
        renew_err,
        swarmit::writer::WriterError::Store(swarmit::store::Error::Rejected(
            swarmit::store::Rejection::LeaseLost
        ))
    ));

    // Appears in failures with downstream child intact and exportable
    let failures = json(owner().args(["task", "failures"])).await;
    assert_eq!(failures["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(failures["tasks"][0]["task_id"], root);
    assert_eq!(
        failures["tasks"][0]["failure"]["reason"],
        "superseded by user"
    );
    assert_eq!(
        failures["tasks"][0]["successors"],
        serde_json::json!([child])
    );

    let exported = json(owner().args(["task", "export", &root])).await;
    assert_eq!(exported["tasks"].as_array().unwrap().len(), 2);

    live.close().await;
    thread.shutdown().await.unwrap();
}
