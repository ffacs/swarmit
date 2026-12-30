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
            diagnostics: None,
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

#[test]
fn retry_task_reopens_failed_task_in_place_with_hint_and_preserves_dependents() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let root = add(&mut store, "root", b"{\"step\":1}", &[]);
    let child = add(&mut store, "child", b"{\"step\":2}", &[&root]);

    let first = claim(&mut store, "s", "c1");
    assert_eq!(first.binding.task_id, root);
    assert_eq!(first.retry_hint, None);
    report(&mut store, &first, "help", Some("Which region?"));

    let failed = store.list_failed_tasks(admin("list")).unwrap();
    assert_eq!(failed.len(), 1);
    let ver = failed[0].node_version;

    // Wrong version rejected with STALE_FAILURE.
    assert!(matches!(
        store.retry_task(admin("bad-ver"), &root, ver + 1, Some(2), Some("us-east-1")),
        Err(Error::Rejected(Rejection::StaleFailure))
    ));
    // Blank hint or zero attempts rejected with INVALID_FAILURE.
    assert!(matches!(
        store.retry_task(admin("bad-hint"), &root, ver, Some(2), Some("   ")),
        Err(Error::Rejected(Rejection::InvalidFailure))
    ));
    assert!(matches!(
        store.retry_task(admin("bad-zero"), &root, ver, Some(0), None),
        Err(Error::Rejected(Rejection::InvalidFailure))
    ));

    // Valid retry reopens root in-place with 2 extra attempts and a human answer hint.
    let retried = store
        .retry_task(admin("retry-1"), &root, ver, Some(2), Some("Use us-east-1"))
        .unwrap();
    assert_eq!(retried.task_id, root);
    assert_eq!(retried.status, Status::Pending);
    assert_eq!(retried.node_version, ver + 1);
    // Replay returns identical receipt.
    assert_eq!(
        store
            .retry_task(admin("retry-1"), &root, ver, Some(2), Some("Use us-east-1"))
            .unwrap(),
        retried
    );

    // Downstream child is preserved intact with the exact same ID and dependency on root.
    let child_details = store.get_task(admin("show-child"), &child).unwrap();
    assert_eq!(child_details.depends_on, vec![root.clone()]);

    // Reopen DB to verify persistence across Master restarts.
    drop(store);
    let mut store = clock.open(&file);

    let second = claim(&mut store, "s", "c2");
    assert_eq!(second.binding.task_id, root);
    assert_eq!(second.attempt_no, 1);
    assert_eq!(second.attempt_limit, 2);
    assert_eq!(second.retry_hint.as_deref(), Some("Use us-east-1"));
    assert_eq!(
        second
            .last_failure
            .as_ref()
            .and_then(|f| f.help_request.as_deref()),
        Some("Which region?")
    );

    // First failure within the 2-attempt reopened cycle auto-retries to 2/2.
    report(&mut store, &second, "transient", None);
    let third = claim(&mut store, "s", "c3");
    assert_eq!(third.binding.task_id, root);
    assert_eq!(third.attempt_no, 2);
    assert_eq!(third.attempt_limit, 2);
    assert_eq!(third.retry_hint.as_deref(), Some("Use us-east-1"));

    // Succeeding unblocks the original child task without any ID churn.
    store
        .deliver_task(
            slave("s", "ok"),
            &third.binding,
            &Outcome::Success {
                outputs: b"{\"region\":\"us-east-1\"}".to_vec(),
            },
        )
        .unwrap();
    let next = claim(&mut store, "s", "c4");
    assert_eq!(next.binding.task_id, child);
    assert_eq!(next.inputs[&root], b"{\"region\":\"us-east-1\"}");
}

#[test]
fn update_task_edits_pending_task_in_place_with_cycle_and_queue_checks() {
    let mut store = Clock::default().open(":memory:");
    store
        .configure_project(
            "survey",
            &[Artifact {
                id: "repo".into(),
                kind: ArtifactKind::Git,
                revision: Some("abc".into()),
                uri: Some("file:///shared/repo.git".into()),
            }],
        )
        .unwrap();
    let a = add(&mut store, "a", b"1", &[]);
    let b = add(&mut store, "b", b"2", &[&a]);
    let c = add(&mut store, "c", b"3", &[&b]);

    let b_before = store.get_task(admin("show-b"), &b).unwrap();
    assert_eq!(b_before.node_version, 1);

    // Stale version rejected.
    assert!(matches!(
        store.update_task(
            admin("stale"),
            &b,
            &TaskUpdate {
                expected_node_version: 99,
                payload: Some(b"20".to_vec()),
                ..Default::default()
            }
        ),
        Err(Error::Rejected(Rejection::StaleNode))
    ));

    // Making b depend on its descendant c introduces a cycle and is rejected.
    assert!(matches!(
        store.update_task(
            admin("cycle"),
            &b,
            &TaskUpdate {
                expected_node_version: 1,
                depends_on: Some(vec![c.clone()]),
                ..Default::default()
            }
        ),
        Err(Error::Rejected(Rejection::Cycle))
    ));

    // Update b in-place: rename, change payload, add scope, and clear depends_on (making b immediately ready!).
    let updated = store
        .update_task(
            admin("upd-b"),
            &b,
            &TaskUpdate {
                expected_node_version: 1,
                name: Some("Updated B".into()),
                payload: Some(b"{\"updated\":true}".to_vec()),
                scope: Some(vec![Grant {
                    id: "repo".into(),
                    access: Access::Read,
                    paths: vec!["src".into()],
                }]),
                depends_on: Some(vec![]),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(updated.task_id, b);
    assert_eq!(updated.status, Status::Pending);
    assert_eq!(updated.node_version, 2);

    let b_after = store.get_task(admin("show-b2"), &b).unwrap();
    assert_eq!(b_after.name.as_deref(), Some("Updated B"));
    assert_eq!(b_after.payload, b"{\"updated\":true}");
    assert!(b_after.depends_on.is_empty());
    assert_eq!(b_after.scope.len(), 1);

    // Both a and b are now ready (b is no longer blocked on a).
    let first = claim(&mut store, "w1", "c1");
    let second = claim(&mut store, "w2", "c2");
    assert_eq!(first.binding.task_id, a);
    assert_eq!(second.binding.task_id, b);

    // Updating a RUNNING task is rejected with NOT_PENDING.
    assert!(matches!(
        store.update_task(
            admin("running"),
            &b,
            &TaskUpdate {
                expected_node_version: 3,
                payload: Some(b"0".to_vec()),
                ..Default::default()
            }
        ),
        Err(Error::Rejected(Rejection::NotPending))
    ));
}

#[test]
fn progress_diagnostics_and_per_task_timeout_roundtrip_end_to_end() {
    let clock = Clock::default();
    let mut store = clock.open(":memory:");
    let created = store
        .add_task_with_options(
            admin("add-t"),
            &NewTask {
                payload: b"{\"work\":1}".to_vec(),
                depends_on: vec![],
                scope: vec![],
            },
            Some("Timed work"),
            &TaskOptions {
                timeout_ms: Some(45_000),
                ..Default::default()
            },
        )
        .unwrap();
    let id = created.task_id;
    let details = store.get_task(admin("show"), &id).unwrap();
    assert_eq!(details.timeout_ms, Some(45_000));

    // Update timeout_ms in-place before claim.
    store
        .update_task(
            admin("upd-timeout"),
            &id,
            &TaskUpdate {
                expected_node_version: 1,
                timeout_ms: Some(90_000),
                ..Default::default()
            },
        )
        .unwrap();

    let a = claim(&mut store, "s", "claim");
    assert_eq!(a.timeout_ms, Some(90_000));

    // Report live progress via lease renewal.
    clock.set(10);
    store
        .renew_lease_with_progress(
            slave("s", "p1"),
            &a.binding,
            Some(&Progress {
                message: Some("Running unit tests (3/10)".into()),
                percent: Some(30),
            }),
        )
        .unwrap();
    let activity = store.project_activity(admin("act"), true).unwrap();
    let slaves = activity.slaves.unwrap();
    assert_eq!(slaves.len(), 1);
    assert_eq!(
        slaves[0].progress_message.as_deref(),
        Some("Running unit tests (3/10)")
    );
    assert_eq!(slaves[0].progress_percent, Some(30));
    assert_eq!(slaves[0].progress_updated_at, Some(10));

    // Invalid progress (>100%) is rejected.
    assert!(matches!(
        store.renew_lease_with_progress(
            slave("s", "p-bad"),
            &a.binding,
            Some(&Progress {
                message: None,
                percent: Some(101),
            }),
        ),
        Err(Error::Rejected(Rejection::InvalidDelivery))
    ));

    // Deliver FAILURE with rich multi-line diagnostics.
    let diag = "stderr:\npanicked at src/main.rs:42: assertion failed\nstack backtrace:\n  0: foo";
    store
        .deliver_with(
            slave("s", "fail-diag"),
            &a.binding,
            &Outcome::Failure {
                reason: "Tests failed".into(),
                help_request: Some("Fix test fixture?".into()),
            },
            &DeliveryExtras {
                snapshot_id: Some(a.snapshot_id.clone()),
                diagnostics: Some(diag.into()),
                ..Default::default()
            },
        )
        .unwrap();

    let failed = store.list_failed_tasks(admin("list-fail")).unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].diagnostics.as_deref(), Some(diag));

    let history = store.task_history(admin("hist"), &id).unwrap();
    assert_eq!(history.attempts.len(), 1);
    assert_eq!(history.attempts[0].diagnostics.as_deref(), Some(diag));
    assert_eq!(
        history.attempts[0].progress_message.as_deref(),
        Some("Running unit tests (3/10)")
    );
    assert_eq!(history.attempts[0].progress_percent, Some(30));
}
