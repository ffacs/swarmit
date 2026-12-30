mod common;
use common::*;
use swarmit::schedule::Status;
use swarmit::store::*;

#[test]
fn reuse_does_not_renew_and_replay_returns_the_current_expiry() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let payload = b" 9007199254740993 ";
    let a = add(&mut store, "a", payload, &[]);
    let b = add(&mut store, "b", b"null", &[]);
    let first = claim(&mut store, "s1", "poll");
    assert_eq!(first.binding.task_id, a);
    assert_eq!(first.payload, payload);
    assert_eq!(claim(&mut store, "s2", "poll").binding.task_id, b);
    clock.set(40);
    assert_eq!(claim(&mut store, "s1", "again"), first);
    assert!(matches!(
        store.renew_lease(slave("s2", "steal"), &first.binding),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    let renewal = store
        .renew_lease(slave("s1", "renew"), &first.binding)
        .unwrap();
    assert_eq!(renewal.expires_at, 140);
    let mut changed = first.binding.clone();
    changed.task_id = b.clone();
    assert!(matches!(
        store.renew_lease(slave("s1", "renew"), &changed),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    clock.set(30);
    assert_eq!(
        store
            .renew_lease(slave("s1", "earlier"), &first.binding)
            .unwrap(),
        renewal
    );
    drop(store);

    clock.set(101);
    let mut store = clock.open(&file);
    let restored = claim(&mut store, "s1", "poll");
    assert_eq!(restored.expires_at, 140);
    assert_eq!(restored.binding, first.binding);
    assert_eq!(
        store
            .renew_lease(slave("s1", "renew"), &first.binding)
            .unwrap(),
        renewal
    );
    let second = store
        .renew_lease(slave("s1", "next"), &first.binding)
        .unwrap();
    assert_eq!(second.expires_at, 201);
    assert_eq!(
        store
            .renew_lease(slave("s1", "renew"), &first.binding)
            .unwrap(),
        second
    );
    assert_eq!(claim(&mut store, "s1", "again").expires_at, 201);
    assert_eq!(
        store.schedule("survey").unwrap().next_ready(),
        Some(b.as_str())
    );
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    let counts: (u64, u64, u64) = db
        .query_row(
            "SELECT graph_version, node_version, (SELECT count(*) FROM attempts WHERE task_id=?1)
         FROM projects JOIN tasks USING(project_id) WHERE task_id=?1",
            [&a],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(counts, (2, 2, 1));
}

#[test]
fn expire_before_fresh_claim_preserves_order_and_rejects_stale_replays() {
    let clock = Clock::default();
    let mut store = clock.open(":memory:");
    let a = add(&mut store, "a", b"true", &[]);
    let b = add(&mut store, "b", b"1", &[]);
    let initial = claim(&mut store, "s1", "original");
    let _ = store
        .renew_lease(slave("s1", "renew"), &initial.binding)
        .unwrap();
    clock.set(100);
    for req in ["renew", "late"] {
        assert!(matches!(
            store.renew_lease(slave("s1", req), &initial.binding),
            Err(Error::Rejected(Rejection::LeaseLost))
        ));
    }
    assert!(matches!(
        store.claim_task(slave("s1", "original")),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    let replacement = claim(&mut store, "s2", "new");
    assert_eq!(replacement.binding.task_id, a);
    assert_ne!(initial.binding.lease_id, replacement.binding.lease_id);
    assert!(matches!(
        store.claim_task(slave("s1", "original")),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    assert_eq!(
        store.schedule("survey").unwrap().next_ready(),
        Some(b.as_str())
    );
    assert_eq!(claim(&mut store, "s1", "fresh").binding.task_id, b);
}

#[test]
fn retries_exhaust_across_restarts_and_wait_replays_do_not_claim() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let root = add(&mut store, "a", b"true", &[]);
    let child = add(&mut store, "child", b"false", &[&root]);
    claim(&mut store, "s1", "start");
    let wait = store.claim_task(slave("s2", "poll")).unwrap();
    assert!(matches!(wait, Claim::Wait { .. }));
    for time in [100, 200] {
        drop(store);
        clock.set(time);
        store = clock.open(&file);
        assert_eq!(store.claim_task(slave("s2", "poll")).unwrap(), wait);
        assert_eq!(
            claim(&mut store, "s2", &time.to_string()).binding.task_id,
            root
        );
    }
    clock.set(300);
    let blocked = store.claim_task(slave("s3", "blocked")).unwrap();
    assert_eq!(
        blocked,
        Claim::Blocked {
            blockers: vec![Blocker {
                task_id: root.clone(),
                reason: "Lease expired".into()
            }],
            retry_after_ms: 10_000,
        }
    );
    let schedule = store.schedule("survey").unwrap();
    assert_eq!(schedule.node(&root).unwrap().status, Status::Failed);
    assert_eq!(schedule.node(&child).unwrap().remaining, 1);
    add(&mut store, "other", b"42", &[]);
    assert_eq!(store.claim_task(slave("s3", "blocked")).unwrap(), blocked);
    assert_eq!(claim(&mut store, "s3", "fresh").payload, b"42");
    assert!(matches!(
        store.claim_task(slave("s4", "also")),
        Ok(Claim::Wait { .. })
    ));
}

#[test]
fn claim_and_renew_use_one_clock_read_each() {
    let time = std::sync::atomic::AtomicI64::new(0);
    let mut store = Store::open_with_clock(
        ":memory:",
        LeasePolicy {
            duration_ms: 100,
            max_attempts: 3,
        },
        move || time.fetch_add(60, std::sync::atomic::Ordering::SeqCst),
    )
    .unwrap();
    add(&mut store, "root", b"1", &[]);
    let first = claim(&mut store, "s", "claim");
    let renewed = store
        .renew_lease(slave("s", "renew"), &first.binding)
        .unwrap();
    assert_eq!(renewed.expires_at, first.expires_at + 60);
}

#[test]
fn rollback_preserves_queue_and_does_not_consume_an_attempt() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let a = add(&mut store, "a", b"null", &[]);
    drop(store);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='ClaimTask'
         BEGIN SELECT RAISE(ABORT, 'write error'); END;",
        )
        .unwrap();
    let mut store = clock.open(&file);
    assert!(matches!(
        store.claim_task(slave("s", "poll")),
        Err(Error::Database(_))
    ));
    assert_eq!(
        store.schedule("survey").unwrap().next_ready(),
        Some(a.as_str())
    );
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM attempts", [], |r| r.get::<_, u32>(0))
            .unwrap(),
        0
    );
    db.execute_batch("DROP TRIGGER fail").unwrap();
    drop(db);
    let mut store = clock.open(&file);
    assert_eq!(claim(&mut store, "s", "poll").binding.task_id, a);
}

#[test]
fn complete_is_project_local_and_only_slaves_can_claim() {
    let mut store = Store::open(":memory:").unwrap();
    assert_eq!(
        store.claim_task(slave("idle", "poll")).unwrap(),
        Claim::Complete
    );
    add(&mut store, "a", b"1", &[]);
    assert!(matches!(
        store.claim_task(admin("poll")),
        Err(Error::Forbidden)
    ));
    assert_eq!(
        store.claim_task(slave("idle", "poll")).unwrap(),
        Claim::Complete
    );
    assert_eq!(
        store
            .claim_task(Call {
                project: "another",
                ..slave("idle", "other")
            })
            .unwrap(),
        Claim::Complete
    );
    let a = claim(&mut store, "idle", "new");
    assert!(matches!(
        store.renew_lease(
            Call {
                project: "another",
                ..slave("idle", "renew")
            },
            &a.binding
        ),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
}

#[test]
fn policy_changes_do_not_reset_the_active_attempt_budget() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open_with_clock(
        &file,
        LeasePolicy {
            duration_ms: 100,
            max_attempts: 2,
        },
        || 0,
    )
    .unwrap();
    let id = add(&mut store, "a", b"0", &[]);
    claim(&mut store, "s", "start");
    drop(store);
    let clock = Clock::default();
    clock.set(100);
    let mut store = clock.open(&file);
    claim(&mut store, "s", "next");
    clock.set(200);
    assert!(matches!(
        store.claim_task(slave("s", "last")).unwrap(),
        Claim::Blocked { .. }
    ));
    assert_eq!(
        store.schedule("survey").unwrap().node(&id).unwrap().status,
        Status::Failed
    );
}

#[test]
fn priority_ordering_and_capability_tag_routing_survive_restart() {
    use std::collections::BTreeSet;
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);

    let low = store
        .add_task_with_options(
            admin("low"),
            &NewTask {
                payload: b"\"low\"".to_vec(),
                depends_on: vec![],
                scope: vec![],
            },
            Some("Low"),
            &TaskOptions {
                priority: -5,
                ..Default::default()
            },
        )
        .unwrap()
        .task_id;
    let normal = add(&mut store, "normal", b"\"normal\"", &[]);
    let high_gpu = store
        .add_task_with_options(
            admin("high-gpu"),
            &NewTask {
                payload: b"\"gpu\"".to_vec(),
                depends_on: vec![],
                scope: vec![],
            },
            Some("GPU High"),
            &TaskOptions {
                priority: 10,
                tags: vec!["gpu".into(), "linux".into()],
                ..Default::default()
            },
        )
        .unwrap()
        .task_id;
    let urgent = store
        .add_task_with_options(
            admin("urgent"),
            &NewTask {
                payload: b"\"urgent\"".to_vec(),
                depends_on: vec![],
                scope: vec![],
            },
            Some("Urgent"),
            &TaskOptions {
                priority: 5,
                ..Default::default()
            },
        )
        .unwrap()
        .task_id;

    // Reload from SQLite to confirm priority and tags persist across restarts.
    drop(store);
    let mut store = clock.open(&file);

    // CPU slave (no capabilities) skips high_gpu and claims urgent (priority 5) before normal (0) and low (-5).
    let no_caps = BTreeSet::new();
    let Claim::Assigned(first) = store
        .claim_task_with_capabilities(slave("cpu", "c1"), &no_caps)
        .unwrap()
    else {
        panic!("expected urgent task");
    };
    assert_eq!(first.binding.task_id, urgent);

    // Slave with only ["gpu"] still cannot claim high_gpu (which requires both "gpu" and "linux");
    // it claims normal (priority 0) instead.
    let gpu_only = BTreeSet::from(["gpu".to_owned()]);
    let Claim::Assigned(second) = store
        .claim_task_with_capabilities(slave("gpu-only", "c2"), &gpu_only)
        .unwrap()
    else {
        panic!("expected normal task");
    };
    assert_eq!(second.binding.task_id, normal);

    // Slave with ["gpu", "linux", "ssd"] matches high_gpu (priority 10) ahead of low (-5).
    let gpu_linux = BTreeSet::from(["gpu".to_owned(), "linux".to_owned(), "ssd".to_owned()]);
    let Claim::Assigned(third) = store
        .claim_task_with_capabilities(slave("gpu-box", "c3"), &gpu_linux)
        .unwrap()
    else {
        panic!("expected high_gpu task");
    };
    assert_eq!(third.binding.task_id, high_gpu);

    // Remaining low task is claimed last.
    let Claim::Assigned(fourth) = store
        .claim_task_with_capabilities(slave("cpu2", "c4"), &no_caps)
        .unwrap()
    else {
        panic!("expected low task");
    };
    assert_eq!(fourth.binding.task_id, low);
}

#[test]
fn update_task_priority_and_tags_reorders_ready_queue() {
    use std::collections::BTreeSet;
    let mut store = Clock::default().open(":memory:");
    let first = add(&mut store, "first", b"1", &[]);
    let second = add(&mut store, "second", b"2", &[]);
    assert_eq!(
        store.schedule("survey").unwrap().next_ready(),
        Some(first.as_str())
    );

    // Boost second's priority above first -> second moves to queue head.
    store
        .update_task(
            admin("boost"),
            &second,
            &TaskUpdate {
                expected_node_version: 1,
                priority: Some(20),
                tags: Some(vec!["special".into()]),
                ..Default::default()
            },
        )
        .unwrap();

    // Without "special" capability, slave still gets first.
    let Claim::Assigned(a) = store
        .claim_task_with_capabilities(slave("plain", "c1"), &BTreeSet::new())
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(a.binding.task_id, first);

    // With "special" capability, slave gets second.
    let special = BTreeSet::from(["special".to_owned()]);
    let Claim::Assigned(b) = store
        .claim_task_with_capabilities(slave("spec", "c2"), &special)
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(b.binding.task_id, second);
}

#[test]
fn observed_deadlines_survive_clock_rollback_and_restart() {
    for replay in [false, true] {
        let file = tempfile::NamedTempFile::new().unwrap();
        let clock = Clock::default();
        let mut store = clock.open(&file);
        add(&mut store, "a", b"null", &[]);
        let first = claim(&mut store, "s", "start");
        clock.set(100);
        let expired = if replay {
            store.claim_task(slave("s", "start")).unwrap_err()
        } else {
            store
                .renew_lease(slave("s", "renew"), &first.binding)
                .unwrap_err()
        };
        assert!(matches!(expired, Error::Rejected(Rejection::LeaseLost)));
        clock.set(99);
        assert!(matches!(
            store.renew_lease(slave("s", "another"), &first.binding),
            Err(Error::Rejected(Rejection::LeaseLost))
        ));
        drop(store);
        let mut store = clock.open(&file);
        assert_ne!(
            claim(&mut store, "s", "new").binding.lease_id,
            first.binding.lease_id
        );
    }
}

#[test]
fn rolled_back_renewal_cannot_extend_a_lease_across_restart() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    add(&mut store, "a", b"0", &[]);
    let first = claim(&mut store, "s", "first");
    drop(store);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='RenewLease'
         BEGIN SELECT RAISE(ABORT, 'write error'); END;",
        )
        .unwrap();
    clock.set(50);
    let mut store = clock.open(&file);
    assert!(matches!(
        store.renew_lease(slave("s", "renew"), &first.binding),
        Err(Error::Database(_))
    ));
    drop(store);
    clock.set(100);
    let mut store = clock.open(&file);
    let next = claim(&mut store, "s", "fresh");
    assert_ne!(next.binding.lease_id, first.binding.lease_id);
    assert_eq!(next.binding.task_id, first.binding.task_id);
}
