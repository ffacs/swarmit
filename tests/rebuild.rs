#[path = "common/cli.rs"]
mod cli;
mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/service.rs"]
mod support;

use common::*;
use std::fs;
use swarmit::{schedule::Status, store::*};

fn failed_diamond(s: &mut Store) -> (Rebuild, String) {
    let root = s
        .add_named_task(
            admin("root"),
            &NewTask {
                depends_on: vec![],
                payload: b"null".to_vec(),
                scope: vec![],
            },
            Some("Collect quotes"),
        )
        .unwrap()
        .task_id;
    let a = add(s, "a", b"0", &[&root]);
    let b = add(s, "b", b"1", &[&root]);
    let external = add(s, "external", b"2", &[]);
    add(s, "join", b"3", &[&a, &b, &external, &root]);
    let work = claim(s, "one", "claim");
    s.deliver_task(
        slave("one", "fail"),
        &work.binding,
        &Outcome::Failure {
            reason: "missing field".into(),
            help_request: Some("which ID?".into()),
        },
    )
    .unwrap();
    let export = s.export_task(admin("export"), &root).unwrap();
    assert_eq!(export.root_task_id, root);
    (review(export), external)
}

fn review(export: TaskExport) -> Rebuild {
    Rebuild {
        root_task_id: export.root_task_id,
        graph_version: export.graph_version,
        node_versions: export
            .tasks
            .iter()
            .map(|task| (task.task_id.clone(), task.node_version))
            .collect(),
        tasks: export
            .tasks
            .into_iter()
            .map(|detail| BatchTask {
                id: detail.task_id,
                name: detail.name,
                task: NewTask {
                    depends_on: detail.depends_on,
                    payload: detail.payload,
                    scope: detail.scope,
                },
                options: TaskOptions {
                    timeout_ms: detail.timeout_ms,
                    priority: detail.priority,
                    tags: detail.tags,
                },
            })
            .collect(),
        replace_subgraph: false,
    }
}

#[test]
fn deep_chain_and_wide_join_survive_export_rebuild_and_restart() {
    const DEPTH: usize = 5_000;
    const WIDTH: usize = 5_000;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("large.db");
    let clock = Clock::default();
    let mut s = clock.open(&db);
    let node = |id: usize, depends_on| BatchTask {
        id: id.to_string(),
        name: None,
        task: NewTask {
            depends_on,
            payload: id.to_string().into_bytes(),
            scope: vec![],
        },
        options: Default::default(),
    };
    let mut batch = vec![node(0, vec![])];
    for id in 1..DEPTH + WIDTH {
        batch.push(node(id, vec![(id.min(DEPTH) - 1).to_string()]));
    }
    let leaves = (DEPTH..DEPTH + WIDTH).map(|id| id.to_string()).collect();
    batch.push(node(DEPTH + WIDTH, leaves));
    batch.reverse(); // Every edge points to a later entry in the document.
    let created = s.add_tasks(admin("graph"), &batch).unwrap();
    assert_eq!(created.graph_version, 1);
    assert_eq!(created.mapping.len(), batch.len());
    let work = claim(&mut s, "worker", "first");
    assert_eq!(work.binding.task_id, created.mapping["0"]);
    s.deliver_task(
        slave("worker", "fail"),
        &work.binding,
        &Outcome::Failure {
            reason: "review".into(),
            help_request: Some("retry?".into()),
        },
    )
    .unwrap();
    let export = s
        .export_task(admin("export"), &work.binding.task_id)
        .unwrap();
    assert_eq!(export.tasks.len(), batch.len());
    assert!(export.delete_order.iter().rev().eq(&export.add_order));
    let mut seen = std::collections::HashSet::new();
    for (task, id) in export.tasks.iter().zip(&export.add_order) {
        assert_eq!(&task.task_id, id);
        let local = std::str::from_utf8(&task.payload).unwrap();
        assert_eq!(id, &created.mapping[local]);
        let source = &batch[batch.len() - 1 - local.parse::<usize>().unwrap()];
        let mut expected: Vec<_> = source
            .task
            .depends_on
            .iter()
            .map(|dep| created.mapping[dep].clone())
            .collect();
        expected.sort_unstable();
        assert_eq!(task.depends_on, expected);
        assert!(task.depends_on.iter().all(|dep| seen.contains(dep)));
        assert!(seen.insert(id));
    }
    assert_eq!(seen.len(), batch.len());
    assert_eq!(export.tasks.last().unwrap().depends_on.len(), WIDTH);
    let plan = review(export);
    let rebuilt = s.rebuild_tasks(admin("replace"), &plan).unwrap();
    assert_eq!(rebuilt.graph_version, 2);
    assert_eq!(rebuilt.mapping.len(), batch.len());
    drop(s);

    let mut s = clock.open(&db);
    assert_eq!(s.rebuild_tasks(admin("replace"), &plan).unwrap(), rebuilt);
    let status = s.project_status(admin("check")).unwrap();
    assert_eq!(status.tasks.len(), 2 * batch.len());
    let (old, fresh) = status.tasks.split_at(batch.len());
    assert!(old.iter().all(|task| task.status == Status::Deleted));
    for (task, source) in fresh.iter().zip(&plan.tasks) {
        assert_eq!(task.status, Status::Pending);
        assert_eq!(task.task_id, rebuilt.mapping[&source.id]);
        let mut parents: Vec<_> = source
            .task
            .depends_on
            .iter()
            .map(|dep| rebuilt.mapping[dep].clone())
            .collect();
        parents.sort_unstable();
        assert_eq!(task.unfinished, parents);
    }
    let root = claim(&mut s, "worker", "restarted");
    assert_eq!(root.binding.task_id, rebuilt.mapping[&plan.root_task_id]);
    success(&mut s, "worker", "pass", &root, b"42");
    let next = claim(&mut s, "worker", "second");
    assert_eq!(next.payload, b"1");
    assert_eq!(next.inputs[&root.binding.task_id], b"42");
}

#[test]
fn changed_incomplete_or_invalid_exports_never_retire_part_of_a_subgraph() {
    let mut s = Store::open(":memory:").unwrap();
    let (plan, external) = failed_diamond(&mut s);
    let before = s.project_status(admin("before")).unwrap();
    let mut cases = Vec::new();
    let mut invalid = plan.clone();
    invalid.tasks.pop();
    cases.push((invalid, "INVALID_BATCH"));
    let mut invalid = plan.clone();
    invalid.tasks[2].id = external;
    cases.push((invalid, "INVALID_BATCH"));
    let mut invalid = plan.clone();
    invalid
        .node_versions
        .insert(plan.root_task_id.clone(), u64::MAX);
    cases.push((invalid, "STALE_NODE"));
    let mut invalid = plan.clone();
    invalid.node_versions.insert(plan.tasks[1].id.clone(), 123);
    cases.push((invalid, "STALE_NODE"));
    let mut invalid = plan.clone();
    invalid.tasks[3].task.payload.clear();
    cases.push((invalid, "INVALID_PAYLOAD"));
    let mut invalid = plan.clone();
    invalid.tasks[0]
        .task
        .depends_on
        .push(plan.tasks[3].id.clone());
    cases.push((invalid, "CYCLE"));
    let mut invalid = plan.clone();
    invalid.tasks[2].task.depends_on = vec!["absent".into()];
    cases.push((invalid, "MISSING_PREREQUISITE"));
    let mut invalid = plan.clone();
    invalid.tasks[1].task.scope.push(Grant {
        id: "missing".into(),
        access: Access::Read,
        paths: vec![],
    });
    cases.push((invalid, "INVALID_SCOPE"));
    for (i, (bad, code)) in cases.into_iter().enumerate() {
        let key = format!("bad-{i}");
        let Err(Error::Rejected(error)) = s.rebuild_tasks(admin(&key), &bad) else {
            panic!()
        };
        assert_eq!(error.code(), code);
        assert!(matches!(
            s.rebuild_tasks(admin(&key), &plan),
            Err(Error::Rejected(Rejection::RequestConflict))
        ));
        let now = s.project_status(admin("after")).unwrap();
        assert_eq!(now.graph_version, before.graph_version);
        assert_eq!(now.tasks, before.tasks);
        assert_eq!(
            s.export_task(admin("check"), &plan.root_task_id)
                .unwrap()
                .tasks
                .len(),
            4
        );
    }
    add(&mut s, "new", b"null", &[]);
    assert!(matches!(
        s.rebuild_tasks(admin("old"), &plan),
        Err(Error::Rejected(Rejection::StaleGraph))
    ));
    assert_eq!(s.list_failed_tasks(admin("failed")).unwrap().len(), 1);
}

#[test]
fn one_rebuild_preserves_history_reuses_external_inputs_and_replays_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("master.db");
    let mut s = Store::open(&db).unwrap();
    let (mut plan, external) = failed_diamond(&mut s);
    let outside = claim(&mut s, "worker", "outside");
    assert_eq!(outside.binding.task_id, external);
    success(&mut s, "worker", "done", &outside, b"42");
    plan.tasks[0].task.payload = br#"{"id":42}"#.to_vec();
    let receipt = s.rebuild_tasks(admin("save"), &plan).unwrap();
    assert_eq!(receipt.graph_version, plan.graph_version + 1);
    assert_eq!(receipt.mapping.len(), 4);
    assert!(s.list_failed_tasks(admin("failed")).unwrap().is_empty());
    for old in &plan.tasks {
        let deleted = s.get_task(admin("history"), &old.id).unwrap();
        assert_eq!(deleted.status, Status::Deleted);
        assert_eq!(deleted.node_version, plan.node_versions[&old.id] + 1);
        assert_ne!(old.id, receipt.mapping[&old.id]);
    }
    let root = claim(&mut s, "worker", "fresh");
    assert_eq!(root.binding.task_id, receipt.mapping[&plan.root_task_id]);
    assert_eq!(root.payload, plan.tasks[0].task.payload);
    assert!(root.last_failure.is_none());
    success(&mut s, "worker", "ok", &root, b"true");
    drop(s);
    let mut s = Store::open(&db).unwrap();
    assert_eq!(s.rebuild_tasks(admin("save"), &plan).unwrap(), receipt);
    assert_eq!(s.project_status(admin("read")).unwrap().tasks.len(), 9);
    for i in 1..=2 {
        let task = claim(&mut s, "worker", &format!("child-{i}"));
        assert_eq!(task.binding.task_id, receipt.mapping[&plan.tasks[i].id]);
        success(&mut s, "worker", &format!("finished-{i}"), &task, b"true");
    }
    let join = claim(&mut s, "worker", "join");
    assert_eq!(join.binding.task_id, receipt.mapping[&plan.tasks[3].id]);
    assert_eq!(join.inputs.len(), 4);
    assert_eq!(join.inputs[&external], b"42");
}

#[tokio::test]
async fn cli_round_trips_a_reviewed_export_and_checks_project_and_role() {
    use cli::*;
    let (master, _, _, thread) = support::setup(|| {
        let mut s = Store::open(":memory:")?;
        failed_diamond(&mut s);
        Ok(s)
    })
    .await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let as_user = |who| client(dir.path(), &live.endpoint, who);
    let owner = || as_user("owner");
    let list = json(owner().args(["task", "failures"])).await;
    let root = list["tasks"][0]["task_id"].as_str().unwrap();
    let doc = success(owner().args(["task", "export", root])).await;
    let args = [
        "task",
        "rebuild",
        "--file",
        "plan.json",
        "--request-id",
        "rebuild",
    ];
    let file = dir.path().join("plan.json");
    fs::write(&file, doc.replace("survey", "another")).unwrap();
    failure(owner().args(args), "different project").await;
    fs::write(&file, doc.replace("\"scope\":[]", "\"scopeX\":[]")).unwrap();
    failure(owner().args(args), "missing dependencies or scope").await;
    let fixed = doc.replace("\"payload\":null", "\"payload\":1234567890123456789012345");
    fs::write(&file, &fixed).unwrap();
    failure(as_user("member").args(args), "PermissionDenied").await;
    let receipt = json(owner().args(args)).await;
    assert_eq!(receipt, json(owner().args(args)).await);
    failure(
        owner().args(["task", "rebuild", "--file", "plan.json"]),
        "STALE_GRAPH",
    )
    .await;
    let new = receipt["mapping"][root].as_str().unwrap();
    assert!(
        success(owner().args(["task", "show", new]))
            .await
            .contains("1234567890123456789012345")
    );
    assert_eq!(
        json(owner().args(["task", "show", new])).await["name"],
        "Collect quotes"
    );
    assert_eq!(
        json(owner().args(["task", "show", root])).await["status"],
        "DELETED"
    );
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn patch_rebuild_updates_root_removes_and_adds_nodes_atomically() {
    use cli::*;
    let (master, _, _, thread) = support::setup(|| {
        let mut s = Store::open(":memory:")?;
        failed_diamond(&mut s);
        Ok(s)
    })
    .await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let owner = || client(dir.path(), &live.endpoint, "owner");

    let list = json(owner().args(["task", "failures"])).await;
    let root = list["tasks"][0]["task_id"].as_str().unwrap().to_owned();
    let exported = json(owner().args(["task", "export", &root])).await;
    let old_a = exported["tasks"][1]["task_id"].as_str().unwrap().to_owned();
    let old_b = exported["tasks"][2]["task_id"].as_str().unwrap().to_owned();
    let old_join = exported["tasks"][3]["task_id"].as_str().unwrap().to_owned();
    let gv = exported["graph_version"].as_u64().unwrap();

    // Stale expected_graph_version fails cleanly before retiring anything
    let stale_patch = dir.path().join("stale.json");
    fs::write(
        &stale_patch,
        serde_json::json!({
            "expected_graph_version": gv + 99,
            "updates": { "root": { "payload": {"fixed": true} } }
        })
        .to_string(),
    )
    .unwrap();
    failure(
        owner().args(["task", "patch-rebuild", &root, "--file", "stale.json"]),
        "STALE_GRAPH",
    )
    .await;

    // Drop old_b, add a new branch `extra`, update root with big int, and rewire old_join
    let patch_file = dir.path().join("patch.json");
    let raw_patch = format!(
        r#"{{
  "expected_graph_version": {gv},
  "updates": {{
    "root": {{ "payload": {{"answer": 9007199254740993}} }},
    "{old_join}": {{ "depends_on": ["{old_a}", "extra"] }}
  }},
  "remove": ["{old_b}"],
  "add": [
    {{ "id": "extra", "name": "Extra check", "depends_on": ["{root}"], "payload": "verify" }}
  ]
}}"#
    );
    fs::write(&patch_file, raw_patch).unwrap();

    let receipt = json(owner().args([
        "task",
        "patch-rebuild",
        &root,
        "--file",
        "patch.json",
        "--request-id",
        "patch-1",
    ]))
    .await;
    assert_eq!(receipt["graph_version"], gv + 1);
    let mapping = receipt["mapping"].as_object().unwrap();
    assert_eq!(mapping.len(), 4);
    assert!(mapping.contains_key(&root));
    assert!(mapping.contains_key(&old_a));
    assert!(mapping.contains_key(&old_join));
    assert!(mapping.contains_key("extra"));
    assert!(!mapping.contains_key(&old_b));

    // Old nodes are all DELETED
    for old in [&root, &old_a, &old_b, &old_join] {
        assert_eq!(
            json(owner().args(["task", "show", old])).await["status"],
            "DELETED"
        );
    }
    // New root preserved name and exact big integer payload
    let new_root = mapping[&root].as_str().unwrap();
    let new_root_raw = success(owner().args(["task", "show", new_root, "--json"])).await;
    assert!(new_root_raw.contains("9007199254740993"));
    assert_eq!(
        json(owner().args(["task", "show", new_root])).await["name"],
        "Collect quotes"
    );
    // New join depends on new old_a and new extra
    let new_join = mapping[&old_join].as_str().unwrap();
    let join_deps = json(owner().args(["task", "show", new_join])).await["depends_on"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(
        join_deps,
        std::collections::HashSet::from([
            mapping[&old_a].as_str().unwrap().to_owned(),
            mapping["extra"].as_str().unwrap().to_owned(),
        ])
    );

    live.close().await;
    thread.shutdown().await.unwrap();
}
