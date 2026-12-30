mod common;
use common::*;
use swarmit::schedule::Status;
use swarmit::store::*;

fn member<'a>(who: &'a str, req: &'a str) -> Call<'a> {
    Call {
        caller: who,
        role: Role::Member,
        ..admin(req)
    }
}

#[test]
fn live_reads_never_consume_work_and_follow_execution_without_graph_changes() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(&file).unwrap();
    let reader = member("alice", "read");
    assert!(store.project_status(reader).unwrap().project_complete);
    let a = add(&mut store, "a", b"true", &[]);
    let b = add(&mut store, "b", b"false", &[&a]);
    let initial = store.project_status(reader).unwrap();
    assert_eq!(initial.tasks[1].unfinished, std::slice::from_ref(&a));
    assert_eq!(initial.tasks[0].status, Status::Pending);
    assert!(!initial.project_complete);
    let details = store.get_task(admin("read"), &a).unwrap();
    assert_eq!(details.status, Status::Pending);
    assert_eq!(details.payload, b"true");
    let job = claim(&mut store, "s", "a");
    assert_eq!(
        store.get_task(admin("read"), &a).unwrap().status,
        Status::Running
    );
    assert_eq!(
        store.project_status(reader).unwrap().tasks[0].status,
        Status::Running
    );
    success(&mut store, "s", "a", &job, b"null");
    let progress = store.project_status(reader).unwrap();
    assert_eq!(progress.graph_version, initial.graph_version);
    assert_eq!(progress.tasks[0].status, Status::Done);
    assert_eq!(progress.tasks[1].depends_on, [a]);
    assert!(progress.tasks[1].unfinished.is_empty());
    let child = claim(&mut store, "s", "b");
    assert_eq!(child.binding.task_id, b);
    success(&mut store, "s", "b", &child, b"1");
    assert!(store.project_status(reader).unwrap().project_complete);
    assert!(matches!(
        store.project_status(slave("s", "read")),
        Err(Error::Forbidden)
    ));
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    let receipts: u32 = db
        .query_row(
            "SELECT count(*) FROM receipts WHERE request_id='read'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(receipts, 0);
}

#[test]
fn task_details_follow_status_edges_after_split_and_deletion() {
    let mut store = Store::open(":memory:").unwrap();
    let done = add(&mut store, "prepare", b"1", &[]);
    let parent = add(&mut store, "parent", b"2", &[&done]);
    let writer = add(&mut store, "writer", b"3", &[&parent, &done]);
    let read = admin("inspect");
    let first = claim(&mut store, "s", "prepare");
    success(&mut store, "s", "prepared", &first, b"null");
    let second = claim(&mut store, "s", "parent");
    let split = Outcome::Split {
        tasks: vec![ProposedTask {
            id: "pick".into(),
            name: None,
            task: NewTask {
                payload: b"null".to_vec(),
                depends_on: vec![],
                scope: vec![],
            },
            options: Default::default(),
        }],
    };
    let result = store
        .deliver_task(slave("s", "split"), &second.binding, &split)
        .unwrap();
    let pick = &result.replacements["pick"];
    let mut expected = vec![done.clone(), pick.clone()];
    expected.sort();
    let task = store.get_task(read, &writer).unwrap();
    assert_eq!(task.depends_on, expected);
    assert_eq!(task.node_version, 2);
    assert_eq!(
        store.get_task(read, pick).unwrap().depends_on,
        std::slice::from_ref(&done)
    );
    assert_eq!(
        store.get_task(read, &parent).unwrap().status,
        Status::Replaced
    );

    store
        .delete_task(admin("remove-writer"), &writer, None)
        .unwrap();
    store.delete_task(admin("remove-pick"), pick, None).unwrap();
    let history = store.get_task(read, &writer).unwrap();
    assert_eq!(history.status, Status::Deleted);
    assert_eq!(history.payload, b"3");
    assert_eq!(history.depends_on, [done]);
    for row in store.project_status(read).unwrap().tasks {
        let detail = store.get_task(read, &row.task_id).unwrap();
        assert_eq!(detail.task_id, row.task_id);
        assert_eq!(detail.node_version, row.node_version);
        assert_eq!(detail.status, row.status);
        assert_eq!(detail.depends_on, row.depends_on);
    }
}

#[test]
fn only_a_project_admin_can_read_task_details_and_observe_lease_expiry() {
    let clock = Clock::default();
    let mut store = clock.open(":memory:");
    let id = add(&mut store, "task", b"null", &[]);
    let read = admin("inspect");
    claim(&mut store, "s", "claim");
    clock.set(100);
    for caller in [member("alice", "read"), slave("s", "read")] {
        assert!(matches!(store.get_task(caller, &id), Err(Error::Forbidden)));
    }
    let other = Call {
        project: "library",
        ..read
    };
    assert!(matches!(
        store.get_task(other, &id),
        Err(Error::Rejected(Rejection::MissingTask))
    ));
    assert!(store.schedule("survey").unwrap().next_ready().is_none());
    let detail = store.get_task(read, &id).unwrap();
    assert_eq!(detail.status, Status::Pending);
    assert_eq!(detail.node_version, 3);
    assert_eq!(
        store.schedule("survey").unwrap().next_ready(),
        Some(id.as_str())
    );
}

#[test]
fn status_preserves_split_history_and_separates_admin_questions() {
    let mut store = Store::open(":memory:").unwrap();
    add(&mut store, "a", b"0", &[]);
    let parent = claim(&mut store, "s", "a");
    let split = Outcome::Split {
        tasks: vec![ProposedTask {
            id: "entry".into(),
            name: None,
            task: NewTask {
                payload: b"1".to_vec(),
                depends_on: vec![],
                scope: vec![],
            },
            options: Default::default(),
        }],
    };
    let receipt = store
        .deliver_task(slave("s", "split"), &parent.binding, &split)
        .unwrap();
    let child = claim(&mut store, "s", "child");
    store
        .deliver_task(
            slave("s", "fail"),
            &child.binding,
            &Outcome::Failure {
                reason: "error details".into(),
                help_request: Some("admin question".into()),
            },
        )
        .unwrap();
    let status = store.project_status(member("alice", "read")).unwrap();
    assert_eq!(status.tasks[0].status, Status::Replaced);
    assert_eq!(status.tasks[0].replacements, receipt.replacements);
    assert!(status.tasks[1].needs_answer);
    assert_eq!(
        status.pending_decisions,
        vec![Decision::Task {
            task_id: child.binding.task_id,
            needs_answer: true
        }]
    );
    let json = serde_json::to_string(&status).unwrap();
    assert!(!json.contains("error details") && !json.contains("admin question"));
}

#[test]
fn status_only_polling_reclaims_due_leases_without_assigning_them() {
    let clock = Clock::default();
    let mut store = clock.open(":memory:");
    let id = add(&mut store, "a", b"0", &[]);
    let read = member("alice", "same read");
    for i in 1..=3 {
        claim(&mut store, "s", &i.to_string());
        clock.set(i * 100);
        let view = store.project_status(read).unwrap();
        assert!(!view.project_complete);
        if i < 3 {
            assert_eq!(view.tasks[0].status, Status::Pending);
            assert_eq!(
                store.schedule("survey").unwrap().next_ready(),
                Some(id.as_str())
            );
        } else {
            assert_eq!(view.tasks[0].status, Status::Failed);
            assert_eq!(view.pending_decisions.len(), 1);
        }
    }
}
