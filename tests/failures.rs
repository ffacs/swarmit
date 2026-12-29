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
fn help_stops_immediately_and_reply_survives_restart_and_transient_failure() {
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
    assert_eq!(first.guidance, None);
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
            guidance: None,
            successors: vec![writer.clone()],
        }]
    );
    for (req, answer) in [("absent", None), ("blank", Some("  "))] {
        assert!(matches!(
            store.retry_task(admin(req), &pick, 3, answer),
            Err(Error::Rejected(Rejection::InvalidGuidance))
        ));
    }
    let retried = store
        .retry_task(admin("answer"), &pick, 3, Some("Use r42"))
        .unwrap();
    assert_eq!(retried.node_version, 4);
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
    // Old claim receipts never expose replies intended for the new attempt.
    assert!(matches!(
        store.claim_task(slave("s", "first")),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    assert_eq!(second.guidance.as_deref(), Some("Use r42"));
    assert_eq!(second.last_failure.as_ref(), Some(&failures[0].failure));
    assert_eq!(second.inputs, first.inputs);
    assert_eq!(second.payload, first.payload);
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
    assert_eq!(third.guidance, second.guidance);
    assert_eq!(third.last_failure.unwrap().help_request, None);
    assert_eq!(
        store
            .schedule("survey")
            .unwrap()
            .node(&writer)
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
    assert_eq!(final_task.binding.task_id, writer);
    assert_eq!(final_task.guidance, None);
    assert_eq!(final_task.inputs[&pick], b"[42]");
}

#[test]
fn only_one_administrator_can_answer_each_failure_and_old_receipts_are_stable() {
    let mut store = Store::open(":memory:").unwrap();
    let id = add(&mut store, "a", b"true", &[]);
    let a = claim(&mut store, "s", "a");
    report(&mut store, &a, "f1", Some("first?"));
    let answer = store
        .retry_task(admin("reply"), &id, 3, Some("first answer"))
        .unwrap();
    let b = claim(&mut store, "s", "b");
    report(&mut store, &b, "f2", Some("second?"));
    assert_eq!(
        store
            .retry_task(admin("reply"), &id, 3, Some("first answer"))
            .unwrap(),
        answer
    );
    let late = Call {
        caller: "another admin",
        ..admin("late")
    };
    assert!(matches!(
        store.retry_task(late, &id, 3, Some("late reply")),
        Err(Error::Rejected(Rejection::StaleFailure))
    ));
    assert!(matches!(
        store.retry_task(slave("s", "retry"), &id, 6, Some("no")),
        Err(Error::Forbidden)
    ));
    let second = store.list_failed_tasks(admin("now")).unwrap();
    assert_eq!(second[0].node_version, 6);
    assert_eq!(second[0].guidance.as_deref(), Some("first answer"));
    assert_eq!(second[0].failure.help_request.as_deref(), Some("second?"));
    assert_eq!(second[0].attempts_used, 1);
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
    store
        .retry_task(admin("reply2"), &id, 6, Some("next answer"))
        .unwrap();
    assert_eq!(
        claim(&mut store, "s", "c").guidance.as_deref(),
        Some("next answer")
    );
}

#[test]
fn exhausted_budget_reopens_with_three_fresh_attempts() {
    let mut store = Store::open(":memory:").unwrap();
    let id = add(&mut store, "a", b"true", &[]);
    for round in 0..2 {
        for i in 1..=3 {
            let request = format!("attempt-{round}-{i}");
            let a = claim(&mut store, "s", &request);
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
        assert_eq!(failures[0].attempts_used, 3);
        assert_eq!(failures[0].failure.help_request, None);
        if round == 0 {
            store
                .retry_task(admin("reset"), &id, failures[0].node_version, None)
                .unwrap();
        }
    }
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
fn reply_and_budget_reset_roll_back_with_the_receipt() {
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
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='RetryTask'
         BEGIN SELECT RAISE(ABORT, 'retry unavailable'); END;",
        )
        .unwrap();
    let mut store = clock.open(&file);
    assert!(matches!(
        store.retry_task(admin("retry"), &id, 3, Some("A")),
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
    assert_eq!(list[0].guidance, None);
    store.retry_task(admin("retry"), &id, 3, Some("A")).unwrap();
    let retry = claim(&mut store, "s", "retry");
    assert_eq!(retry.guidance.as_deref(), Some("A"));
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
    store
        .retry_task(admin("retry"), &id, failures[0].node_version, None)
        .unwrap();
    assert_eq!(
        store.schedule("survey").unwrap().next_ready(),
        Some(id.as_str())
    );
    assert!(store.list_failed_tasks(before).unwrap().is_empty());
}
