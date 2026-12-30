mod common;
use common::*;
use swarmit::schedule::Status;
use swarmit::store::*;

fn report(store: &mut Store, assignment: &Assignment, req: &str, help: Option<&str>) -> Delivered {
    store
        .deliver_task(
            slave("s", req),
            &assignment.binding,
            &Outcome::Failure {
                reason: "Missing approvals".into(),
                help_request: help.map(str::to_owned),
            },
        )
        .unwrap()
}

#[test]
fn help_stops_immediately_and_rebuilt_tasks_reuse_only_their_declared_inputs() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let prepare = add(&mut store, "p", b"0", &[]);
    let pick = add(&mut store, "pick", b"42", &[&prepare]);
    let writer = add(&mut store, "writer", b"null", &[&pick]);
    let p = claim(&mut store, "s", "p");
    success(&mut store, "s", "p", &p, b"9007199254740993");
    let first = claim(&mut store, "s", "first");
    assert_eq!(first.last_failure, None);
    clock.set(20);
    let failed = report(&mut store, &first, "help", Some("Which IDs?"));
    assert_eq!(failed.status, Status::Failed);
    let independent = add(&mut store, "extra", b"true", &[]);
    assert_eq!(
        claim(&mut store, "other", "extra").binding.task_id,
        independent
    );
    drop(store);
    let mut store = clock.open(&file);
    let failures = store.list_failed_tasks(admin("list")).unwrap();
    assert_eq!(
        failures,
        vec![FailedTask {
            task_id: pick.clone(),
            node_version: 3,
            attempts_used: 1,
            attempts_allowed: 3,
            failed_at: 20,
            failure: Failure {
                reason: "Missing approvals".into(),
                help_request: Some("Which IDs?".into())
            },
            successors: vec![writer.clone()],
        }]
    );
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
    store
        .delete_task(admin("remove-writer"), &writer, Some(1))
        .unwrap();
    store
        .delete_task(admin("retire"), &pick, Some(failures[0].node_version))
        .unwrap();
    let replacement = add(&mut store, "new-pick", br#""Use r42""#, &[&prepare]);
    let new_writer = add(&mut store, "new-writer", b"null", &[&replacement]);
    assert_ne!(replacement, pick);
    assert_ne!(new_writer, writer);
    assert_eq!(store.list_failed_tasks(admin("list")).unwrap(), failures);
    assert!(store.list_failed_tasks(admin("fresh")).unwrap().is_empty());
    let member = Call {
        role: Role::Member,
        ..admin("list")
    };
    assert!(matches!(
        store.list_failed_tasks(member),
        Err(Error::Forbidden)
    ));
    drop(store);
    let mut store = clock.open(&file);
    let second = claim(&mut store, "s", "second");
    assert!(matches!(
        store.claim_task(slave("s", "first")),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    assert_eq!(second.binding.task_id, replacement);
    assert_eq!(second.last_failure, None);
    assert_eq!(second.inputs, first.inputs);
    assert_eq!(second.payload, br#""Use r42""#);
    assert_ne!(second.binding.lease_id, first.binding.lease_id);
    assert_eq!(
        report(&mut store, &first, "help", Some("Which IDs?")),
        failed
    );
    assert_eq!(
        report(&mut store, &second, "temporary", None).status,
        Status::Pending
    );
    let third = claim(&mut store, "s", "third");
    assert_eq!(third.binding.task_id, replacement);
    assert_eq!(third.payload, second.payload);
    let last = third.last_failure.unwrap();
    assert_eq!(last.reason, "Missing approvals");
    assert_eq!(last.help_request, None);
    assert_eq!(
        store
            .schedule("survey")
            .unwrap()
            .node(&new_writer)
            .unwrap()
            .remaining,
        1
    );
    store
        .deliver_task(
            slave("s", "done"),
            &third.binding,
            &Outcome::Success {
                outputs: b"[42]".into(),
            },
        )
        .unwrap();
    let final_task = claim(&mut store, "s", "w");
    assert_eq!(final_task.binding.task_id, new_writer);
    assert_eq!(final_task.last_failure, None);
    assert_eq!(final_task.inputs[&replacement], b"[42]");
    assert!(!final_task.inputs.contains_key(&pick));
}

#[test]
fn replaying_a_deletion_cannot_remove_a_new_failure_at_the_same_version() {
    let mut store = Store::open(":memory:").unwrap();
    let id = add(&mut store, "a", b"true", &[]);
    let a = claim(&mut store, "s", "a");
    report(&mut store, &a, "f1", Some("first?"));
    let deleted = store.delete_task(admin("remove"), &id, Some(3)).unwrap();
    let replacement = add(&mut store, "b", b"false", &[]);
    let b = claim(&mut store, "s", "b");
    report(&mut store, &b, "f2", Some("second?"));
    assert_eq!(
        store.delete_task(admin("remove"), &id, Some(3)).unwrap(),
        deleted
    );
    let late = Call {
        caller: "another admin",
        ..admin("late")
    };
    assert!(matches!(
        store.delete_task(late, &id, Some(3)),
        Err(Error::Rejected(Rejection::MissingTask))
    ));
    assert!(matches!(
        store.delete_task(slave("s", "remove"), &replacement, Some(3)),
        Err(Error::Forbidden)
    ));
    let second = store.list_failed_tasks(admin("now")).unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].task_id, replacement);
    assert_eq!(second[0].node_version, 3);
    assert_eq!(second[0].failure.help_request.as_deref(), Some("second?"));
    assert_eq!(second[0].attempts_used, 1);
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
}

#[test]
fn exhausted_tasks_stay_failed_and_new_tasks_get_their_own_budget() {
    let mut store = Store::open(":memory:").unwrap();
    for round in 0..2 {
        let id = add(&mut store, &format!("task-{round}"), b"true", &[]);
        for i in 1..=3 {
            let request = format!("attempt-{round}-{i}");
            let a = claim(&mut store, "s", &request);
            assert_eq!(a.binding.task_id, id);
            assert_eq!(a.last_failure.is_some(), i > 1);
            assert_eq!(
                report(&mut store, &a, &request, None).status,
                if i < 3 {
                    Status::Pending
                } else {
                    Status::Failed
                }
            );
        }
        let failures = store
            .list_failed_tasks(admin(&format!("list-{round}")))
            .unwrap();
        assert_eq!(failures.len(), round + 1);
        assert_eq!(failures[round].task_id, id);
        for failure in &failures {
            assert_eq!(failure.attempts_used, 3);
            assert_eq!(failure.attempts_allowed, 3);
            assert_eq!(failure.failure.help_request, None);
        }
        let poll = store
            .claim_task(slave("s", &format!("blocked-{round}")))
            .unwrap();
        assert!(matches!(poll, Claim::Blocked { blockers, .. } if blockers.len() == round + 1));
    }
}

#[test]
fn an_already_reopened_task_from_an_older_master_starts_a_fresh_budget() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let id = add(&mut store, "a", b"true", &[]);
    for key in ["first", "second", "third"] {
        let task = claim(&mut store, "s", key);
        report(&mut store, &task, key, None);
    }
    drop(store);
    // Simulate the persisted state after the old Master reopened the task
    // but before any Slave claimed it.
    let changed = rusqlite::Connection::open(&file)
        .unwrap()
        .execute(
            "UPDATE tasks SET status='PENDING', node_version=node_version+1
         WHERE task_id=?1 AND status='FAILED'",
            [&id],
        )
        .unwrap();
    assert_eq!(changed, 1);
    let mut store = clock.open(&file);
    let task = claim(&mut store, "s", "next");
    assert_eq!(task.binding.task_id, id);
    report(&mut store, &task, "ask", Some("Which IDs?"));
    let list = store.list_failed_tasks(admin("review")).unwrap();
    assert_eq!(list[0].attempts_used, 1);
    assert_eq!(list[0].attempts_allowed, 3);
}

#[test]
fn malformed_reports_leave_the_assignment_live() {
    let mut store = Store::open(":memory:").unwrap();
    add(&mut store, "a", b"true", &[]);
    let a = claim(&mut store, "s", "first");
    for (reason, help) in [(" ", None), ("failed", Some("\n"))] {
        let outcome = Outcome::Failure {
            reason: reason.into(),
            help_request: help.map(str::to_owned),
        };
        assert!(matches!(
            store.deliver_task(slave("s", &format!("bad-{reason}")), &a.binding, &outcome),
            Err(Error::Rejected(Rejection::InvalidFailure))
        ));
    }
    assert!(
        serde_json::from_str::<Outcome>(r#"{"outcome":"FAILURE","reason":"no","outputs":[]}"#)
            .is_err()
    );
    assert!(
        serde_json::from_str::<Outcome>(r#"{"outcome":"SUCCESS","outputs":[],"help_request":"?"}"#)
            .is_err()
    );
    assert_eq!(claim(&mut store, "s", "again"), a);
}

#[test]
fn retiring_a_failure_rolls_back_with_the_deletion_receipt() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let id = add(&mut store, "root", b"42", &[]);
    let first = claim(&mut store, "s", "start");
    report(&mut store, &first, "failed", Some("which?"));
    drop(store);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='DeleteTask'
         BEGIN SELECT RAISE(ABORT, 'deletion unavailable'); END;",
        )
        .unwrap();
    let mut store = clock.open(&file);
    assert!(matches!(
        store.delete_task(admin("remove"), &id, Some(3)),
        Err(Error::Database(_))
    ));
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
    drop(store);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch("DROP TRIGGER fail")
        .unwrap();
    let mut store = clock.open(&file);
    let list = store.list_failed_tasks(admin("check")).unwrap();
    assert_eq!(list[0].attempts_used, 1);
    assert_eq!(list[0].node_version, 3);
    assert_eq!(list[0].failure.help_request.as_deref(), Some("which?"));
    store.delete_task(admin("remove"), &id, Some(3)).unwrap();
    assert!(store.list_failed_tasks(admin("after")).unwrap().is_empty());
    assert_eq!(
        store.claim_task(slave("s", "idle")).unwrap(),
        Claim::Complete
    );
}

#[test]
fn failure_list_orders_by_failure_time_not_creation_order() {
    let clock = Clock::default();
    let mut store = clock.open(":memory:");
    let a = add(&mut store, "a", b"0", &[]);
    let b = add(&mut store, "b", b"1", &[]);
    let first = claim(&mut store, "s", "a");
    let second = claim(&mut store, "other", "b");
    clock.set(5);
    store
        .deliver_task(
            slave("other", "fail"),
            &second.binding,
            &Outcome::Failure {
                reason: "issue".into(),
                help_request: Some("which?".into()),
            },
        )
        .unwrap();
    clock.set(8);
    report(&mut store, &first, "fail", Some("how?"));
    let failures = store.list_failed_tasks(admin("list")).unwrap();
    assert_eq!(
        failures.into_iter().map(|f| f.task_id).collect::<Vec<_>>(),
        vec![b, a]
    );
}

#[test]
fn administrator_sees_expired_final_attempt_without_another_slave() {
    let clock = Clock::default();
    let mut store = clock.open(":memory:");
    let id = add(&mut store, "task", b"0", &[]);
    for time in [0, 100, 200] {
        clock.set(time);
        claim(&mut store, "s", &time.to_string());
    }
    let before = admin("before");
    assert!(store.list_failed_tasks(before).unwrap().is_empty());
    clock.set(310);
    assert!(store.list_failed_tasks(before).unwrap().is_empty());
    let failures = store.list_failed_tasks(admin("now")).unwrap();
    assert_eq!(failures[0].task_id, id);
    assert_eq!(failures[0].failed_at, 300);
    assert_eq!(failures[0].attempts_used, 3);
    assert_eq!(failures[0].failure.reason, "Lease expired");
    assert!(matches!(
        store.claim_task(slave("s", "idle")).unwrap(),
        Claim::Blocked { blockers, .. } if blockers[0].task_id == id
    ));
    assert_eq!(store.list_failed_tasks(admin("again")).unwrap(), failures);
    assert!(store.list_failed_tasks(before).unwrap().is_empty());
}
