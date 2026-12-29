mod common;
use common::*;
use swarmit::schedule::Status;
use swarmit::store::*;

#[test]
fn delete_leaves_first_and_replay_dependency_conflicts_after_restart() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(&file).unwrap();
    let a = add(&mut store, "a", b"0", &[]);
    let b = add(&mut store, "b", b"1", &[&a]);
    let c = add(&mut store, "c", b"2", &[&a]);
    let mut children = vec![b.clone(), c.clone()];
    children.sort();
    let blocked = admin("blocked");
    assert!(
        matches!(store.delete_task(blocked,&a,None), Err(Error::Rejected(Rejection::HasDependents(ids))) if ids==children)
    );
    store.delete_task(admin("b"), &b, None).unwrap();
    assert_eq!(
        store
            .schedule("survey")
            .unwrap()
            .dependents(&a)
            .collect::<Vec<_>>(),
        [c.as_str()]
    );
    store.delete_task(admin("c"), &c, Some(1)).unwrap();
    drop(store);
    let mut store = Store::open(&file).unwrap();
    assert!(
        matches!(store.delete_task(blocked,&a,None), Err(Error::Rejected(Rejection::HasDependents(ids))) if ids==children)
    );
    let deleted = store.delete_task(admin("new"), &a, None).unwrap();
    assert_eq!(deleted.status, Status::Deleted);
    assert!(matches!(
        store.delete_task(admin("after"), &a, None),
        Err(Error::Rejected(Rejection::MissingTask))
    ));
    assert_eq!(store.delete_task(admin("new"), &a, None).unwrap(), deleted);
    assert!(matches!(
        store.delete_task(admin("new"), &a, Some(1)),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    assert!(
        matches!(store.add_task(admin("late"),&NewTask{depends_on:vec![a.clone()],payload:b"0".to_vec(),scope:vec![]}),
        Err(Error::Rejected(Rejection::MissingPrerequisite(id))) if id==a)
    );
    drop(store);
    let mut store = Store::open(&file).unwrap();
    assert!(store.schedule("survey").unwrap().node(&a).is_none());
    assert_eq!(
        store.claim_task(slave("s", "idle")).unwrap(),
        Claim::Complete
    );
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    let counts:(u32,u32)=db.query_row(
        "SELECT graph_version,(SELECT count(*) FROM tasks WHERE status='DELETED' AND node_version=2) FROM projects",
        [],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert_eq!(counts, (6, 3));
}

#[test]
fn deleting_a_non_head_ready_leaf_preserves_order_and_claims_prevent_deletion() {
    let mut store = Store::open(":memory:").unwrap();
    let a = add(&mut store, "a", b"0", &[]);
    let b = add(&mut store, "b", b"1", &[]);
    let c = add(&mut store, "c", b"2", &[]);
    assert!(matches!(
        store.delete_task(slave("s", "d"), &b, None),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        store.delete_task(admin("stale"), &b, Some(0)),
        Err(Error::Rejected(Rejection::StaleNode))
    ));
    store.delete_task(admin("delete"), &b, None).unwrap();
    let first = claim(&mut store, "s", "first");
    assert_eq!(first.binding.task_id, a);
    assert!(matches!(
        store.delete_task(admin("running"), &a, None),
        Err(Error::Rejected(Rejection::NotDeletable { .. }))
    ));
    success(&mut store, "s", "done", &first, b"0");
    assert!(matches!(
        store.delete_task(admin("done"), &a, None),
        Err(Error::Rejected(Rejection::NotDeletable { .. }))
    ));
    assert_eq!(claim(&mut store, "s", "next").binding.task_id, c);
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
}

#[test]
fn retry_and_delete_cannot_both_win_and_unfinished_references_survive_deletion() {
    for retry_first in [false, true] {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut store = Store::open(&file).unwrap();
        let root = add(&mut store, "a", b"0", &[]);
        let t = add(&mut store, "t", b"1", &[&root]);
        let first = claim(&mut store, "s", "first");
        success(&mut store, "s", "done", &first, b"42");
        let child = claim(&mut store, "s", "next");
        store
            .deliver_task(
                slave("s", "fail"),
                &child.binding,
                &Outcome::Failure {
                    reason: "missing".into(),
                    help_request: Some("which?".into()),
                },
            )
            .unwrap();
        assert!(matches!(
            store.delete_task(admin("unchecked"), &t, None),
            Err(Error::Rejected(Rejection::StaleFailure))
        ));
        assert!(matches!(
            store.delete_task(admin("old"), &t, Some(1)),
            Err(Error::Rejected(Rejection::StaleFailure))
        ));
        if retry_first {
            store
                .retry_task(admin("retry"), &t, 3, Some("first"))
                .unwrap();
            assert!(matches!(
                store.delete_task(admin("delete"), &t, Some(3)),
                Err(Error::Rejected(Rejection::StaleNode))
            ));
            assert_eq!(
                store.schedule("survey").unwrap().next_ready(),
                Some(t.as_str())
            );
        } else {
            store.delete_task(admin("delete"), &t, Some(3)).unwrap();
            assert!(matches!(
                store.retry_task(admin("retry"), &t, 3, Some("first")),
                Err(Error::Rejected(Rejection::StaleFailure))
            ));
            assert_eq!(
                store.claim_task(slave("s", "idle")).unwrap(),
                Claim::Complete
            );
        }
        assert!(store.list_failed_tasks(admin("list")).unwrap().is_empty());
        drop(store);
        drop(Store::open(&file).unwrap());
        let db = rusqlite::Connection::open(&file).unwrap();
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM input_refs WHERE consumer_id=?1",
                [t],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            1
        );
    }
}

#[test]
fn failed_receipt_insert_keeps_both_the_leaf_and_its_backlink() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut store = Store::open(&file).unwrap();
    let a = add(&mut store, "a", b"0", &[]);
    let b = add(&mut store, "b", b"1", &[&a]);
    let other = Call {
        project: "other",
        ..admin("delete")
    };
    assert!(matches!(
        store.delete_task(other, &b, None),
        Err(Error::Rejected(Rejection::MissingTask))
    ));
    drop(store);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='DeleteTask'
         BEGIN SELECT RAISE(ABORT, 'no receipt'); END;",
        )
        .unwrap();
    let mut store = Store::open(&file).unwrap();
    let call = admin("delete");
    assert!(matches!(
        store.delete_task(call, &b, None),
        Err(Error::Database(_))
    ));
    let schedule = store.schedule("survey").unwrap();
    assert_eq!(schedule.node(&b).unwrap().remaining, 1);
    assert_eq!(schedule.dependents(&a).collect::<Vec<_>>(), [b.as_str()]);
    drop(store);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch("DROP TRIGGER fail")
        .unwrap();
    let mut store = Store::open(&file).unwrap();
    assert_eq!(
        store.delete_task(call, &b, None).unwrap().status,
        Status::Deleted
    );
    assert_eq!(store.schedule("survey").unwrap().dependents(&a).count(), 0);
}

#[test]
fn failed_non_leaf_reports_successors_even_without_a_reviewed_version() {
    let mut store = Store::open(":memory:").unwrap();
    let a = add(&mut store, "a", b"1", &[]);
    let b = add(&mut store, "b", b"2", &[&a]);
    let first = claim(&mut store, "s", "claim");
    store
        .deliver_task(
            slave("s", "fail"),
            &first.binding,
            &Outcome::Failure {
                reason: "missing".into(),
                help_request: Some("which?".into()),
            },
        )
        .unwrap();
    assert!(matches!(store.delete_task(admin("blocked"), &a, None),
        Err(Error::Rejected(Rejection::HasDependents(ids))) if ids==[b]));
    assert_eq!(
        store.schedule("survey").unwrap().node(&a).unwrap().status,
        Status::Failed
    );
}

#[test]
fn active_successors_do_not_hide_a_non_deletable_state() {
    let mut store = Store::open(":memory:").unwrap();
    let a = add(&mut store, "a", b"0", &[]);
    let b = add(&mut store, "b", b"1", &[&a]);
    let first = claim(&mut store, "s", "claim");
    for (request, expected) in [("running", Status::Running), ("done", Status::Done)] {
        if expected == Status::Done {
            success(&mut store, "s", "save", &first, b"1");
        }
        let Err(Error::Rejected(Rejection::NotDeletable { status, successors })) =
            store.delete_task(admin(request), &a, None)
        else {
            panic!("expected a state conflict")
        };
        assert_eq!(status, expected);
        assert_eq!(successors, std::slice::from_ref(&b));
    }
}
