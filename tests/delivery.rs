mod common;
use common::*;
use swarmit::schedule::Status;
use swarmit::store::*;

#[test]
fn survey_join_receives_only_direct_outputs_once_across_restart() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let root = add(&mut store, "a", br#""Prepare""#, &[]);
    let count = add(&mut store, "b", b"true", &[&root]);
    let pick = add(&mut store, "c", b"42", &[&root]);
    let writer = add(&mut store, "d", br#""Write""#, &[&count, &pick]);
    let a = claim(&mut store, "s1", "root");
    assert_eq!(a.binding.task_id, root);
    assert!(a.inputs.is_empty());
    let prepared = b" [9007199254740993] ";
    success(&mut store, "s1", "prepare", &a, prepared);
    let b = claim(&mut store, "s1", "count");
    let c = claim(&mut store, "s2", "pick");
    assert_eq!(b.inputs[&root], prepared);
    assert_eq!(c.inputs, b.inputs);
    let counts = br#"{"count":18}"#;
    let quotes = br#"{"count":2,"sources":["r1","r2"]}"#;
    let receipt = success(&mut store, "s1", "delivered", &b, counts);
    assert_eq!(receipt.status, Status::Done);
    drop(store);

    let db = rusqlite::Connection::open(&file).unwrap();
    let refs = db
        .prepare("SELECT consumer_id FROM input_refs")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(refs, std::slice::from_ref(&pick));
    drop(db);
    let mut store = clock.open(&file);
    assert_eq!(success(&mut store, "s1", "delivered", &b, counts), receipt);
    assert_eq!(
        store
            .schedule("survey")
            .unwrap()
            .node(&writer)
            .unwrap()
            .remaining,
        1
    );
    assert_eq!(claim(&mut store, "s2", "pick"), c);
    assert!(matches!(
        store.claim_task(slave("s1", "waiting")),
        Ok(Claim::Wait { .. })
    ));
    success(&mut store, "s2", "quotes", &c, quotes);
    let d = claim(&mut store, "s1", "writer");
    assert_eq!(d.binding.task_id, writer);
    assert_eq!(d.payload, br#""Write""#);
    assert_eq!(d.inputs.len(), 2);
    assert_eq!(d.inputs[&count], counts);
    assert_eq!(d.inputs[&pick], quotes);
    success(&mut store, "s1", "done", &d, b"null");
    assert_eq!(
        store.claim_task(slave("s2", "finish")).unwrap(),
        Claim::Complete
    );
    let later = add(&mut store, "e", b"0", &[&root, &writer]);
    let e = claim(&mut store, "s1", "later");
    assert_eq!(e.binding.task_id, later);
    assert_eq!(e.inputs[&root], prepared);
    assert_eq!(e.inputs[&writer], b"null");
}

#[test]
fn malformed_stale_and_conflicting_deliveries_cannot_publish() {
    let clock = Clock::default();
    let mut store = clock.open(":memory:");
    let a = add(&mut store, "a", b"1", &[]);
    add(&mut store, "b", b"2", &[&a]);
    let first = claim(&mut store, "s1", "first");
    let null = Outcome::Success {
        outputs: b"null".to_vec(),
    };
    for (i, invalid) in [b"".as_slice(), b"{", b"null 0", b"\"\xff\""]
        .iter()
        .enumerate()
    {
        assert!(matches!(
            store.deliver_task(
                slave("s1", &i.to_string()),
                &first.binding,
                &Outcome::Success {
                    outputs: invalid.to_vec()
                }
            ),
            Err(Error::Rejected(Rejection::InvalidOutputs))
        ));
    }
    assert!(matches!(
        store.deliver_task(slave("s2", "bad"), &first.binding, &null),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    assert_eq!(claim(&mut store, "s1", "again"), first);
    clock.set(100);
    let replacement = claim(&mut store, "s2", "new");
    assert!(matches!(
        store.deliver_task(slave("s1", "late"), &first.binding, &null),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
    let call = slave("s2", "done");
    let receipt = store
        .deliver_task(call, &replacement.binding, &null)
        .unwrap();
    assert!(matches!(
        store.deliver_task(
            call,
            &replacement.binding,
            &Outcome::Success {
                outputs: b" null".into()
            }
        ),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    assert_eq!(
        store
            .deliver_task(call, &replacement.binding, &null)
            .unwrap(),
        receipt
    );
    assert!(matches!(
        store.claim_task(slave("s2", "new")),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    assert_eq!(claim(&mut store, "s1", "consumer").inputs[&a], b"null");
}

#[test]
fn delivery_rollback_keeps_inputs_and_lease_until_a_later_commit() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let a = add(&mut store, "a", b"1", &[]);
    let b = add(&mut store, "b", b"2", &[&a]);
    let c = add(&mut store, "c", b"3", &[&b]);
    let producer = claim(&mut store, "s", "p");
    success(&mut store, "s", "publish", &producer, b"42");
    let consumer = claim(&mut store, "s", "c");
    drop(store);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='DeliverTask'
         BEGIN SELECT RAISE(ABORT, 'disk error'); END;",
        )
        .unwrap();
    let mut store = clock.open(&file);
    let outcome = Outcome::Success {
        outputs: b"false".to_vec(),
    };
    let call = slave("s", "save");
    assert!(matches!(
        store.deliver_task(call, &consumer.binding, &outcome),
        Err(Error::Database(_))
    ));
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    let counts: (u32, u32) = db
        .query_row(
            "SELECT (SELECT count(*) FROM input_refs),(SELECT count(*) FROM deliveries)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (1, 1));
    db.execute_batch("DROP TRIGGER fail").unwrap();
    drop(db);
    let mut store = clock.open(&file);
    assert_eq!(claim(&mut store, "s", "c"), consumer);
    store
        .deliver_task(call, &consumer.binding, &outcome)
        .unwrap();
    assert_eq!(
        store.schedule("survey").unwrap().next_ready(),
        Some(c.as_str())
    );
}

#[test]
fn expired_consumer_reuses_the_same_delivery_reference() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let a = add(&mut store, "a", b"1", &[]);
    add(&mut store, "b", b"2", &[&a]);
    let first = claim(&mut store, "s1", "first");
    let delivered = success(&mut store, "s1", "result", &first, b" 9.00 ");
    let job = claim(&mut store, "s1", "next");
    clock.set(100);
    let retry = claim(&mut store, "s2", "retry");
    assert_ne!(retry.binding.lease_id, job.binding.lease_id);
    assert_eq!(retry.inputs, job.inputs);
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    let reference: (u32, String) = db
        .query_row(
            "SELECT count(*),min(delivery_id) FROM input_refs",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(reference, (1, delivered.delivery_id));
}

#[test]
fn startup_finishes_interrupted_cleanup_without_losing_outputs_or_receipts() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let clock = Clock::default();
    let mut store = clock.open(&file);
    let a = add(&mut store, "a", b"1", &[]);
    let b = add(&mut store, "b", b"2", &[&a]);
    add(&mut store, "c", b"3", &[&b]);
    let producer = claim(&mut store, "s", "p");
    success(&mut store, "s", "p", &producer, b"42");
    let consumer = claim(&mut store, "s", "c");
    drop(store);
    // Leave the database as it would look immediately after commit but
    // before input cleanup, without interrupting a real SQLite writer.
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER pause BEFORE DELETE ON input_refs BEGIN SELECT RAISE(ABORT,'cleanup unavailable'); END;",
        )
        .unwrap();
    let mut store = clock.open(&file);
    let receipt = success(&mut store, "s", "c", &consumer, b"43");
    drop(store);
    let mut store = clock.open(&file);
    assert_eq!(success(&mut store, "s", "c", &consumer, b"43"), receipt);
    assert!(store.schedule("survey").unwrap().next_ready().is_some());
    drop(store);
    let db = rusqlite::Connection::open(&file).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM input_refs", [], |r| r
            .get::<_, u32>(0))
            .unwrap(),
        1
    );
    db.execute_batch("DROP TRIGGER pause").unwrap();
    drop(db);
    drop(clock.open(&file));
    let db = rusqlite::Connection::open(&file).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM input_refs", [], |r| r
            .get::<_, u32>(0))
            .unwrap(),
        0
    );
    drop(db);
    let mut store = clock.open(&file);
    assert_eq!(success(&mut store, "s", "c", &consumer, b"43"), receipt);
    assert_eq!(claim(&mut store, "s", "next").inputs[&b], b"43");
    assert_eq!(store.schedule("survey").unwrap().next_ready(), None);
}
