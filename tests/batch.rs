#[path = "common/cli.rs"]
mod cli;
mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/service.rs"]
mod support;

use common::*;
use std::fs;
use support::{request, setup};
use swarmit::{rpc, service, store::*};

fn node(id: &str, deps: &[&str]) -> BatchTask {
    BatchTask {
        id: id.into(),
        name: None,
        task: NewTask {
            depends_on: deps.iter().copied().map(String::from).collect(),
            payload: b"null".to_vec(),
            scope: vec![],
        },
        options: Default::default(),
    }
}

#[test]
fn forward_references_share_one_version_and_replay_the_same_ids_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.db");
    let mut s = Store::open(&path).unwrap();
    let outside = add(&mut s, "outside", b"0", &[]);
    let tasks = vec![
        node("join", &["left", "right", &outside]),
        node("left", &["source"]),
        node("right", &["source"]),
        node("source", &[]),
    ];
    let receipt = s.add_tasks(admin("create"), &tasks).unwrap();
    assert_eq!(receipt.graph_version, 2);
    assert_eq!(receipt.mapping.len(), 4);
    let first = claim(&mut s, "one", "start");
    assert_eq!(first.binding.task_id, outside);
    let source = claim(&mut s, "two", "next");
    assert_eq!(source.binding.task_id, receipt.mapping["source"]);
    success(&mut s, "two", "done", &source, b"true");
    let left = claim(&mut s, "two", "take-left");
    assert_eq!(left.binding.task_id, receipt.mapping["left"]);
    drop(s);
    let mut s = Store::open(path).unwrap();
    assert_eq!(s.add_tasks(admin("create"), &tasks).unwrap(), receipt);
    let status = s.project_status(admin("read")).unwrap();
    assert_eq!(status.tasks.len(), 5);
    let join = &status.tasks[1];
    assert_eq!(join.task_id, receipt.mapping["join"]);
    assert_eq!(join.unfinished.len(), 3);
    assert!(join.unfinished.contains(&outside));
    assert!(matches!(
        s.add_tasks(admin("create"), &tasks[1..]),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
}

#[test]
fn invalid_batches_roll_back_all_changes_and_retain_only_the_rejection() {
    let mut s = Store::open(":memory:").unwrap();
    let history = add(&mut s, "old", b"null", &[]);
    s.delete_task(admin("remove"), &history, None).unwrap();
    let mut invalid = node("b", &[]);
    invalid.task.payload.clear();
    for (index, (tasks, code)) in [
        (vec![], "INVALID_BATCH"),
        (vec![node(" ", &[])], "INVALID_LOCAL_ID"),
        (vec![node(&history, &[])], "INVALID_LOCAL_ID"),
        (vec![node("a", &[]), node("a", &[])], "INVALID_LOCAL_ID"),
        (vec![node("a", &[]), invalid], "INVALID_PAYLOAD"),
        (
            vec![node("a", &[]), node("b", &[&history])],
            "MISSING_PREREQUISITE",
        ),
        (
            vec![node("a", &[]), node("b", &["a", "a"])],
            "DUPLICATE_PREREQUISITE",
        ),
        (
            vec![node("a", &[]), node("b", &["c"]), node("c", &["b"])],
            "CYCLE",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let id = index.to_string();
        for _ in 0..2 {
            let Err(Error::Rejected(r)) = s.add_tasks(admin(&id), &tasks) else {
                panic!()
            };
            assert_eq!(r.code(), code);
        }
        assert!(matches!(
            s.add_tasks(admin(&id), &[node("fixed", &[])]),
            Err(Error::Rejected(Rejection::RequestConflict))
        ));
    }
    let status = s.project_status(admin("read")).unwrap();
    assert_eq!(status.graph_version, 2);
    assert_eq!(status.tasks.len(), 1);
    assert!(status.project_complete);
}

#[tokio::test]
async fn mapping_must_fit_before_commit_and_a_small_client_can_retry() {
    let (server, _, _, thread) = setup(|| Store::open(":memory:")).await;
    let mut body = rpc::AddTasksRequest {
        project_id: "survey".into(),
        request_id: "bad".into(),
        tasks: (0..32)
            .map(|i| rpc::BatchTask {
                id: i.to_string(),
                payload: Some(b"true".to_vec()),
                ..Default::default()
            })
            .collect(),
    };
    body.tasks[0].payload = None;
    let err = server
        .add_tasks(request("owner", body.clone()))
        .await
        .unwrap_err();
    assert_eq!(service::rejection(&err).unwrap().code, "INVALID_PAYLOAD");
    body.tasks[0].payload = Some(b"null".to_vec());
    let err = server
        .add_tasks(request("owner", body.clone()))
        .await
        .unwrap_err();
    assert_eq!(service::rejection(&err).unwrap().code, "REQUEST_CONFLICT");
    body.request_id = "master".into();
    let tiny = server
        .clone()
        .with_response_limit(service::ResponseLimit::new(1024).unwrap());
    let err = tiny
        .add_tasks(request("owner", body.clone()))
        .await
        .unwrap_err();
    assert_eq!(service::rejection(&err).unwrap().code, "BATCH_TOO_LARGE");
    body.request_id = "client".into();
    let mut small = request("owner", body.clone());
    small
        .metadata_mut()
        .insert("swarmit-response-bytes", "1024".parse().unwrap());
    let err = server.add_tasks(small).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert!(service::rejection(&err).is_none());
    let reply = server
        .add_tasks(request("owner", body))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.graph_version, 1);
    assert_eq!(reply.mapping.len(), 32);
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn cli_batch_preserves_opaque_json_and_enforces_permissions() {
    use cli::*;
    let (master, _, _, thread) = setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let as_user = |who| client(dir.path(), &live.endpoint, who);
    let args = [
        "task",
        "add-batch",
        "--file",
        "tasks.json",
        "--request-id",
        "dag",
    ];
    let file = dir.path().join("tasks.json");
    fs::write(
        &file,
        r#"{"tasks":[{"id":"a","payload":true,"payload":null}]}"#,
    )
    .unwrap();
    failure(as_user("owner").args(args), "duplicate field").await;
    let raw = r#"{"$serde_json::private::RawValue": 1e1000, "n": 18446744073709551616000}"#;
    fs::write(&file,format!(r#"{{"tasks":[{{"id":"join","name":"Brief","depends_on":["a"],"payload":null}},{{"id":"a","payload":{raw}}}]}}"#)).unwrap();
    failure(as_user("member").args(args), "PermissionDenied").await;
    let created = json(as_user("owner").args(args)).await;
    assert_eq!(created, json(as_user("owner").args(args)).await);
    let id = created["mapping"]["a"].as_str().unwrap();
    let detail = success(as_user("owner").args(["task", "show", id, "--json"])).await;
    assert!(detail.contains(raw));
    let join = created["mapping"]["join"].as_str().unwrap();
    let joined = json(as_user("owner").args(["task", "show", join])).await;
    assert_eq!(joined["depends_on"], serde_json::json!([id]));
    assert!(joined["payload"].is_null());
    assert_eq!(joined["name"], "Brief");
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn add_batch_dry_run_validates_cycles_deps_and_scopes_without_writing() {
    use cli::*;
    let (master, _, writer, thread) = support::setup(|| {
        let mut s = Store::open(":memory:")?;
        s.configure_project(
            "survey",
            &[
                Artifact {
                    id: "report".into(),
                    kind: ArtifactKind::File,
                    revision: None,
                    uri: None,
                },
                Artifact {
                    id: "repo".into(),
                    kind: ArtifactKind::Git,
                    revision: None,
                    uri: None,
                },
            ],
        )?;
        Ok(s)
    })
    .await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let owner = || client(dir.path(), &live.endpoint, "owner");

    // Valid DAG dry-run writes nothing
    let valid_file = dir.path().join("valid.json");
    fs::write(
        &valid_file,
        r#"{"tasks":[
            {"id":"b","depends_on":["a"],"payload":{"step":"b"},"scope":[{"id":"repo","access":"write","paths":["src"]}]},
            {"id":"a","payload":{"step":"a"},"scope":[{"id":"report","access":"read"}]}
        ]}"#,
    )
    .unwrap();
    let ok = json(owner().args(["task", "add-batch", "--file", "valid.json", "--dry-run"])).await;
    assert_eq!(ok["dry_run"], true);
    assert_eq!(ok["valid"], true);
    assert_eq!(ok["task_count"], 2);
    assert_eq!(ok["issues"].as_array().unwrap().len(), 0);
    assert_eq!(
        writer
            .call(|s| s.project_status(admin("check")))
            .await
            .unwrap()
            .tasks
            .len(),
        0
    );

    // Invalid DAG collects multiple issues in one pass (cycle + missing dep + file paths + unknown artifact)
    let bad_file = dir.path().join("bad.json");
    fs::write(
        &bad_file,
        r#"{"tasks":[
            {"id":"x","depends_on":["y","missing-parent"],"payload":1,"scope":[{"id":"report","access":"read","paths":["sub"]}]},
            {"id":"y","depends_on":["x"],"payload":2,"scope":[{"id":"ghost","access":"write"}]}
        ]}"#,
    )
    .unwrap();
    let report = json(owner().args(["task", "add-batch", "--file", "bad.json", "--dry-run"])).await;
    assert_eq!(report["valid"], false);
    let codes: std::collections::HashSet<&str> = report["issues"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["code"].as_str().unwrap())
        .collect();
    assert!(codes.contains("CYCLE"));
    assert!(codes.contains("MISSING_PREREQUISITE"));
    assert!(codes.contains("INVALID_SCOPE"));

    live.close().await;
    thread.shutdown().await.unwrap();
}
