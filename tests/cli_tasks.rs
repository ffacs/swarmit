#[path = "common/cli.rs"]
mod cli;
mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/service.rs"]
mod support;

use cli::*;
use std::fs;
use swarmit::store::{Outcome, Store};
use tokio_util::sync::CancellationToken;

fn needs_help() -> swarmit::store::Result<Store> {
    let mut s = Store::open(":memory:")?;
    let parent = common::add(&mut s, "pick", b"true", &[]);
    common::add(&mut s, "writer", b"false", &[&parent]);
    let work = common::claim(&mut s, "worker", "first");
    s.deliver_task(
        common::slave("worker", "fail"),
        &work.binding,
        &Outcome::Failure {
            reason: "No consent record\n\x1b[34m".into(),
            help_request: Some("哪些引文可以用？".into()),
        },
    )?;
    Ok(s)
}

#[tokio::test]
async fn show_reads_failed_and_waiting_tasks_before_rebuilding_them() {
    let (master, _, _, thread) = support::setup(needs_help).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let as_user = |who| client(dir.path(), &live.endpoint, who);
    let owner = || as_user("owner");
    let list = json(owner().args(["task", "failures"])).await;
    let failed = &list["tasks"][0];
    let id = failed["task_id"].as_str().unwrap();
    let child = failed["successors"][0].as_str().unwrap();
    let show = [
        "task",
        "show",
        id,
        "--project",
        "survey",
        "--request-id",
        "inspect",
    ];
    let detail = json(owner().args(show)).await;
    assert_eq!(
        detail,
        serde_json::json!({
            "task_id": id, "node_version": 3, "status": "FAILED",
            "depends_on": [], "payload": true, "scope": []
        })
    );
    let waiting = json(owner().args(["task", "show", child])).await;
    assert_eq!(waiting["depends_on"], serde_json::json!([id]));
    let text = success(owner().args(["task", "show", child])).await;
    assert!(text.contains(&format!("{child}  version 1  PENDING")));
    assert!(text.contains(id) && text.contains("false") && text.contains("[]"));
    failure(as_user("member").args(show), "PermissionDenied").await;
    failure(owner().args(["task", "show", "missing"]), "MISSING_TASK").await;

    success(owner().args(["task", "delete", child])).await;
    success(owner().args([
        "task",
        "delete",
        id,
        "--expected-node-version",
        &detail["node_version"].to_string(),
    ]))
    .await;
    let retired = json(owner().args(show)).await;
    assert_eq!(retired["status"], "DELETED");
    assert_eq!(retired["node_version"], 4);
    assert_eq!(retired["payload"], detail["payload"]);

    let revised = json(owner().args(["task", "add", "--payload", r#""use r42""#])).await;
    let new_id = revised["task_id"].as_str().unwrap();
    let rebuilt = json(owner().args([
        "task",
        "add",
        "--payload",
        &waiting["payload"].to_string(),
        "--depends-on",
        new_id,
    ]))
    .await;
    let current = json(owner().args(["task", "show", rebuilt["task_id"].as_str().unwrap()])).await;
    assert_eq!(current["payload"], waiting["payload"]);
    assert_eq!(current["depends_on"], serde_json::json!([new_id]));
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn review_and_delete_use_the_exact_failed_version_and_request_identity() {
    let (master, auth, writer, thread) = support::setup(needs_help).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let as_user = |who| client(dir.path(), &live.endpoint, who);
    let read = [
        "task",
        "failures",
        "--project",
        "survey",
        "--request-id",
        "review",
    ];
    let listed = json(as_user("owner").args(read)).await;
    let task = &listed["tasks"][0];
    assert_eq!(task["node_version"], 3);
    assert_eq!(task["attempts_used"], 1);
    assert_eq!(task["failure"]["reason"], "No consent record\n\x1b[34m");
    let id = task["task_id"].as_str().unwrap();
    let child = task["successors"][0].as_str().unwrap();
    let text = success(as_user("owner").args(read)).await;
    assert!(text.starts_with(&format!("{id}  version 3  blocks {child}\n")));
    assert!(text.contains("哪些引文可以用？"));
    assert!(!text.contains('\x1b'));
    let denied = failure(as_user("member").args(read), "PermissionDenied").await;
    assert!(!denied.contains(id) && !denied.contains("test-member"));
    assert!(task.get("guidance").is_none());
    failure(
        as_user("owner").args(["task", "retry", id]),
        "unrecognized subcommand 'retry'",
    )
    .await;
    let remove = |key: &str, version: &str| {
        let mut cmd = as_user("owner");
        cmd.args([
            "task",
            "delete",
            id,
            "--expected-node-version",
            version,
            "--request-id",
            key,
        ]);
        cmd
    };
    let blocked = failure(&mut remove("blocked", "3"), "HAS_DEPENDENTS").await;
    assert!(blocked.contains(child));
    success(as_user("owner").args(["task", "delete", child])).await;
    let receipt = success(&mut remove("retire", "3")).await;
    assert_eq!(receipt, format!("{id}  DELETED\n"));
    assert_eq!(
        json(as_user("owner").args(["task", "failures"])).await["tasks"],
        serde_json::json!([])
    );
    let created = json(as_user("owner").args(["task", "add", "--payload", r#""只用 r42""#])).await;
    assert_ne!(created["task_id"], id);
    let next = writer
        .call(|s| Ok(common::claim(s, "next", "again")))
        .await
        .unwrap();
    assert_eq!(next.binding.task_id, created["task_id"]);
    assert_eq!(next.payload, r#""只用 r42""#.as_bytes());
    writer
        .call(move |s| {
            s.deliver_task(
                common::slave("next", "new-help"),
                &next.binding,
                &Outcome::Failure {
                    reason: "new".into(),
                    help_request: Some("Which citation format?".into()),
                },
            )
        })
        .await
        .unwrap();
    assert_eq!(success(&mut remove("retire", "3")).await, receipt);
    assert_eq!(json(&mut remove("retire", "3")).await["status"], "DELETED");
    let err = failure(&mut remove("retire", "2"), "REQUEST_CONFLICT").await;
    assert!(err.contains("retire"));
    failure(&mut remove("fresh", "3"), "MISSING_TASK").await;
    assert_eq!(json(as_user("owner").args(read)).await, listed);
    let current = json(as_user("owner").args(["task", "failures"])).await;
    assert_eq!(current["tasks"][0]["task_id"], created["task_id"]);
    assert_eq!(current["tasks"][0]["failure"]["reason"], "new");
    auth.replace(&support::config("member")).unwrap();
    failure(as_user("owner").args(read), "PermissionDenied").await;
    failure(&mut remove("retire", "3"), "PermissionDenied").await;
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_private_tls_master_requires_the_matching_trust_anchor() {
    use tonic::transport::{Identity, Server, ServerTlsConfig, server::TcpIncoming};
    let (master, _, _, thread) = support::setup(needs_help).await;
    let dir = tempfile::tempdir().unwrap();
    let issue = || rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).unwrap();
    let cert = issue();
    fs::write(dir.path().join("ca.pem"), cert.cert.pem()).unwrap();
    fs::write(dir.path().join("wrong.pem"), issue().cert.pem()).unwrap();
    let tls = ServerTlsConfig::new().identity(Identity::from_pem(
        cert.cert.pem(),
        cert.signing_key.serialize_pem(),
    ));
    let mut server = Server::builder().tls_config(tls).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("https://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let serving = tokio::spawn(
        server
            .add_service(master.grpc_service())
            .serve_with_incoming_shutdown(
                TcpIncoming::from(listener),
                stop.clone().cancelled_owned(),
            ),
    );
    let read = |file: &str| {
        let mut cmd = client(dir.path(), &endpoint, "owner");
        cmd.args(["task", "failures", "--ca-cert", file]);
        cmd
    };
    let listed = json(&mut read("ca.pem")).await;
    assert_eq!(
        listed["tasks"][0]["failure"]["help_request"],
        "哪些引文可以用？"
    );
    let err = failure(&mut read("wrong.pem"), "request").await;
    assert!(!err.contains("test-owner"));
    assert!(err.to_lowercase().contains("certificate"), "{err}");
    stop.cancel();
    serving.await.unwrap().unwrap();
    thread.shutdown().await.unwrap();
}
