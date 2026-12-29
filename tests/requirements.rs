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
fn versions_are_durable_and_only_current_authorized_callers_can_edit() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let submit = member("alice", "new");
    assert!(matches!(
        store.submit_requirement(member("alice", "bad"), " \n "),
        Err(Error::Rejected(Rejection::BlankGoal))
    ));
    let first = store
        .submit_requirement(submit, " Count respondents ")
        .unwrap();
    assert_eq!(first.requirement_version, 1);
    assert_eq!(first.state, PlanningState::PendingPlan);
    let id = &first.requirement_id;
    assert!(matches!(
        store.claim_task(slave("s", "idle")).unwrap(),
        Claim::Wait { .. }
    ));
    assert!(matches!(
        store.revise_requirement(member("bob", "edit"), id, 1, "mine"),
        Err(Error::Forbidden)
    ));
    clock.set(20);
    let next = store
        .revise_requirement(admin("edit"), id, 1, "Write a brief")
        .unwrap();
    assert_eq!(next.requirement_version, 2);
    assert!(matches!(
        store.revise_requirement(member("alice", "late"), id, 1, "other"),
        Err(Error::Rejected(Rejection::StaleRequirement))
    ));
    assert!(matches!(
        store.revise_requirement(member("alice", "bad-edit"), id, 2, " "),
        Err(Error::Rejected(Rejection::BlankGoal))
    ));
    assert!(matches!(
        store.revise_requirement(member("owner", "edit"), id, 1, "Write a brief"),
        Err(Error::Forbidden)
    ));
    drop(store);

    clock.set(30);
    let mut store = clock.open(&file);
    assert_eq!(
        store
            .submit_requirement(submit, " Count respondents ")
            .unwrap(),
        first
    );
    assert_eq!(
        store
            .revise_requirement(admin("edit"), id, 1, "Write a brief")
            .unwrap(),
        next
    );
    assert!(matches!(
        store.submit_requirement(submit, "Count respondents"),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    store
        .submit_requirement(member("bob", "new"), "Another")
        .unwrap();
    let status = store
        .project_status(member("bob", "read"), Some(id))
        .unwrap();
    assert_eq!(status.observed_at, 30);
    assert_eq!(status.graph_version, 0);
    assert!(!status.project_complete);
    assert_eq!(status.requirements.len(), 2);
    let r = &status.requirements[0];
    assert_eq!(r.submitter, "alice");
    assert_eq!(r.history.len(), 2);
    assert_eq!(r.history[0].goal, " Count respondents ");
    assert_eq!(r.history[0].author, "alice");
    assert_eq!(r.history[1].author, "owner");
    assert_eq!(r.history[1].created_at, 20);
    assert_eq!(r.current, r.history[1]);
    assert!(status.requirements[1].history.is_empty());
    assert!(matches!(
        store.project_status(
            Call {
                project: "elsewhere",
                ..admin("read")
            },
            Some(id)
        ),
        Err(Error::Rejected(Rejection::MissingRequirement))
    ));
    store
        .revise_requirement(member("alice", "new edit"), id, 2, "third")
        .unwrap();
}

#[test]
fn live_reads_never_consume_work_and_follow_execution_without_graph_changes() {
    let mut store = Store::open(":memory:").unwrap();
    let reader = member("alice", "read");
    assert!(store.project_status(reader, None).unwrap().project_complete);
    let a = add(&mut store, "a", b"true", &[]);
    let b = add(&mut store, "b", b"false", &[&a]);
    let initial = store.project_status(reader, None).unwrap();
    assert_eq!(initial.tasks[1].unfinished, std::slice::from_ref(&a));
    assert_eq!(initial.tasks[0].status, Status::Pending);
    assert!(!initial.project_complete);
    let job = claim(&mut store, "s", "a");
    assert_eq!(
        store.project_status(reader, None).unwrap().tasks[0].status,
        Status::Running
    );
    success(&mut store, "s", "a", &job, b"null");
    let progress = store.project_status(reader, None).unwrap();
    assert_eq!(progress.graph_version, initial.graph_version);
    assert_eq!(progress.tasks[0].status, Status::Done);
    assert_eq!(progress.tasks[1].depends_on, [a]);
    assert!(progress.tasks[1].unfinished.is_empty());
    let child = claim(&mut store, "s", "b");
    assert_eq!(child.binding.task_id, b);
    success(&mut store, "s", "b", &child, b"1");
    assert!(store.project_status(reader, None).unwrap().project_complete);
    assert!(matches!(
        store.project_status(slave("s", "read"), None),
        Err(Error::Forbidden)
    ));
}

#[test]
fn status_redacts_planning_errors_and_shows_unresolved_work() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(&file).unwrap();
    let r = store
        .submit_requirement(member("alice", "new"), "Plan for f-1")
        .unwrap();
    drop(store);
    rusqlite::Connection::open(&file).unwrap().execute_batch(
        "UPDATE requirement_versions SET state='PLAN_FAILED',last_error='admin detail',failure_id='f-1'"
    ).unwrap();
    let mut store = Store::open(&file).unwrap();
    let privileged = store.project_status(admin("read"), None).unwrap();
    let admin_view = serde_json::to_value(&privileged).unwrap();
    let current = &admin_view["requirements"][0]["current"];
    assert_eq!(current["last_error"], "admin detail");
    assert_eq!(current["failure_id"], "f-1");
    let demoted = store
        .project_status(member("owner", "read"), Some(&r.requirement_id))
        .unwrap();
    // A UUID or a member's goal may legitimately contain the same text as a
    // failure ID. Check the restricted fields on every serialized revision.
    let check_member = |status: &ProjectStatus, goals: &[&str]| {
        let json = serde_json::to_value(status).unwrap();
        let requirement = &json["requirements"][0];
        let history = requirement["history"].as_array().unwrap();
        assert_eq!(history.len(), goals.len());
        for (revision, goal) in history.iter().zip(goals) {
            assert_eq!(revision["goal"], *goal);
        }
        assert_eq!(requirement["current"], *history.last().unwrap());
        for revision in history.iter().chain([&requirement["current"]]) {
            assert!(revision.get("last_error").is_none());
            assert!(revision.get("failure_id").is_none());
        }
        assert!(!json.to_string().contains("admin detail"));
        assert!(
            !json["pending_decisions"]
                .to_string()
                .contains(r#""failure_id":"#)
        );
    };
    check_member(&demoted, &["Plan for f-1"]);
    assert_eq!(
        demoted.pending_decisions,
        [Decision::Planning {
            requirement_id: r.requirement_id.clone(),
            version: 1
        }]
    );
    assert!(!demoted.project_complete);
    let blocked = store.claim_task(slave("s", "blocked")).unwrap();
    assert!(matches!(&blocked, Claim::Blocked{failed_requirements,..} if
        failed_requirements == &[PlanningBlocker { requirement_id: r.requirement_id.clone(), version: 1, reason: PlanningBlockReason::AttemptsExhausted }]));
    store
        .revise_requirement(member("alice", "edit"), &r.requirement_id, 1, "Again")
        .unwrap();
    assert!(matches!(
        store.claim_task(slave("s", "wait")),
        Ok(Claim::Wait { .. })
    ));
    assert_eq!(store.claim_task(slave("s", "blocked")).unwrap(), blocked);
    let revised = store
        .project_status(admin("fresh"), Some(&r.requirement_id))
        .unwrap();
    assert!(revised.pending_decisions.is_empty());
    let prior = &revised.requirements[0].history[0];
    assert_eq!(prior.last_error.as_deref(), Some("admin detail"));
    assert_eq!(prior.failure_id, None);
    let after_edit = store
        .project_status(member("owner", "read"), Some(&r.requirement_id))
        .unwrap();
    check_member(&after_edit, &["Plan for f-1", "Again"]);
}

#[test]
fn status_preserves_split_history_and_separates_admin_questions() {
    let mut store = Store::open(":memory:").unwrap();
    add(&mut store, "a", b"0", &[]);
    let parent = claim(&mut store, "s", "a");
    let split = Outcome::Split {
        tasks: vec![ProposedTask {
            id: "entry".into(),
            task: NewTask {
                payload: b"1".to_vec(),
                depends_on: vec![],
                scope: vec![],
            },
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
    let status = store.project_status(member("alice", "read"), None).unwrap();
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
fn a_failed_revision_transaction_cannot_change_an_existing_assignment() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let submitted = store
        .submit_requirement(member("alice", "submit"), "Count")
        .unwrap();
    let id = &submitted.requirement_id;
    add(&mut store, "manual", br#""existing work""#, &[]);
    let job = claim(&mut store, "s", "first");
    drop(store);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='ReviseRequirement'
         BEGIN SELECT RAISE(ABORT,'revision error'); END;",
        )
        .unwrap();
    let mut store = clock.open(&file);
    let edit = member("alice", "revision");
    assert!(matches!(
        store.revise_requirement(edit, id, 1, "Write"),
        Err(Error::Database(_))
    ));
    assert_eq!(
        store
            .project_status(admin("view"), Some(id))
            .unwrap()
            .requirements[0]
            .history
            .len(),
        1
    );
    drop(store);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch("DROP TRIGGER fail")
        .unwrap();
    let mut store = clock.open(&file);
    let next = store.revise_requirement(edit, id, 1, "Write").unwrap();
    assert_eq!(next.requirement_version, 2);
    assert_eq!(claim(&mut store, "s", "first"), job);
    success(&mut store, "s", "done", &job, b"18");
    let status = store.project_status(admin("view"), Some(id)).unwrap();
    assert_eq!(status.tasks[0].status, Status::Done);
    assert_eq!(status.requirements[0].history.len(), 2);
    assert!(!status.project_complete);
    assert!(matches!(
        store.claim_task(slave("s", "fresh")).unwrap(),
        Claim::Wait { .. }
    ));
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    let receipts: u32 = db
        .query_row(
            "SELECT count(*) FROM receipts WHERE request_id='view'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(receipts, 0);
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
        let view = store.project_status(read, None).unwrap();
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

#[test]
fn historical_plan_links_resolve_to_current_replacements_only() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(&file).unwrap();
    let id = store
        .submit_requirement(admin("goal"), "report")
        .unwrap()
        .requirement_id;
    let original = add(&mut store, "task", b"0", &[]);
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    db.execute("UPDATE requirement_versions SET state='PLANNED'", [])
        .unwrap();
    db.execute(
        "INSERT INTO plan_tasks VALUES ('survey',?1,1,?2)",
        [&id, &original],
    )
    .unwrap();
    drop(db);
    let mut store = Store::open(&file).unwrap();
    for (i, names) in [vec!["next"], vec!["keep", "remove"]]
        .into_iter()
        .enumerate()
    {
        let task = claim(&mut store, "s", &i.to_string());
        let split = Outcome::Split {
            tasks: names
                .into_iter()
                .map(|name| ProposedTask {
                    id: name.into(),
                    task: NewTask {
                        payload: b"0".to_vec(),
                        scope: vec![],
                        depends_on: vec![],
                    },
                })
                .collect(),
        };
        let receipt = store
            .deliver_task(slave("s", &i.to_string()), &task.binding, &split)
            .unwrap();
        if i == 1 {
            store
                .delete_task(admin("remove"), &receipt.replacements["remove"], None)
                .unwrap();
            store
                .revise_requirement(admin("revise"), &id, 1, "second")
                .unwrap();
            let status = store.project_status(admin("status"), Some(&id)).unwrap();
            let old = &status.requirements[0].history[0];
            assert_eq!(old.task_ids, std::slice::from_ref(&original));
            assert_eq!(
                old.active_task_ids,
                std::slice::from_ref(&receipt.replacements["keep"])
            );
            assert!(status.requirements[0].current.active_task_ids.is_empty());
        }
    }
}
