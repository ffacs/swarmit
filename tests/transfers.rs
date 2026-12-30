mod common;
#[path = "common/files.rs"]
mod files;

use common::*;
use files::*;
use std::io::Read;
use swarmit::{schedule::Status, store::*};

fn upload(
    s: &mut Store,
    a: &Assignment,
    caller: &str,
    id: &str,
    name: &str,
    bytes: &[u8],
) -> Attachment {
    send(s, slave(caller, id), header(a, name, bytes), &[bytes]).unwrap()
}

fn select(a: &Assignment, items: &[&Attachment]) -> DeliveryExtras {
    DeliveryExtras {
        snapshot_id: Some(a.snapshot_id.clone()),
        attachment_ids: items.iter().map(|f| f.attachment_id.clone()).collect(),
        ..Default::default()
    }
}

fn deliver(
    s: &mut Store,
    caller: &str,
    a: &Assignment,
    key: &str,
    items: &[&Attachment],
) -> Result<Delivered> {
    s.deliver_with(
        slave(caller, key),
        &a.binding,
        &Outcome::Success {
            outputs: b"null".to_vec(),
        },
        &select(a, items),
    )
}

fn read(
    s: &mut Store,
    caller: &str,
    a: &Assignment,
    item: &Attachment,
    request: &str,
) -> Result<Vec<u8>> {
    let download =
        s.download_attachment(slave(caller, request), &a.binding, &item.attachment_id)?;
    assert_eq!(download.descriptor(), item);
    let mut data = vec![];
    download.open()?.read_to_end(&mut data)?;
    Ok(data)
}

#[test]
fn ordered_files_are_grouped_by_direct_producer_and_retained_across_consumers() {
    let (dir, clock, mut s, a) = fixture();
    assert!(a.input_attachments.is_empty());
    let aid = &a.binding.task_id;
    let b_id = add(&mut s, "b", b"true", &[]);
    let c_id = add(&mut s, "c", b"true", &[aid, &b_id]);
    let d_id = add(&mut s, "d", b"true", &[aid, &b_id]);
    let b = claim(&mut s, "two", "b");
    let first = upload(&mut s, &a, "one", "chart", "chart.svg", b"<svg/>");
    let second = upload(&mut s, &a, "one", "data", "raw.csv", b"one,two");
    let spare = upload(&mut s, &a, "one", "unused", "draft", b"private");
    let same = upload(&mut s, &b, "two", "chart", "chart.svg", b"other");
    let receipt = deliver(&mut s, "one", &a, "done", &[&second, &first]).unwrap();
    assert_eq!(receipt.status, Status::Done);
    assert_eq!(
        receipt.integrated_revision.as_deref(),
        Some(a.snapshot_id.as_str())
    );
    assert_eq!(blobs(&dir).len(), 3);
    deliver(&mut s, "two", &b, "done", &[&same]).unwrap();
    drop(s);
    let mut s = reopen(&dir, &clock);
    assert_eq!(
        deliver(&mut s, "one", &a, "done", &[&second, &first]).unwrap(),
        receipt
    );
    assert!(matches!(
        deliver(&mut s, "one", &a, "done", &[&first, &second]),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    let c = claim(&mut s, "laptop", "c");
    let d = claim(&mut s, "desktop", "d");
    assert_eq!(c.binding.task_id, c_id);
    assert_eq!(d.binding.task_id, d_id);
    assert_eq!(c.input_attachments, d.input_attachments);
    assert_eq!(c.inputs[aid], b"null");
    assert_eq!(c.input_attachments[aid], [second.clone(), first.clone()]);
    assert_eq!(c.input_attachments[&b_id], std::slice::from_ref(&same));
    assert_eq!(
        read(&mut s, "laptop", &c, &first, "download").unwrap(),
        b"<svg/>"
    );
    assert_eq!(
        read(&mut s, "laptop", &c, &first, "download").unwrap(),
        b"<svg/>"
    );
    assert!(matches!(
        read(&mut s, "laptop", &c, &second, "download"),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    assert!(matches!(
        read(&mut s, "laptop", &c, &spare, "unused"),
        Err(Error::Rejected(Rejection::UnavailableAttachment))
    ));
    assert!(matches!(
        read(&mut s, "desktop", &c, &first, "wrong-holder"),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    success(&mut s, "laptop", "complete", &c, b"true");
    assert!(matches!(
        read(&mut s, "laptop", &c, &first, "download"),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    drop(s);
    let mut s = reopen(&dir, &clock);
    assert_eq!(
        read(&mut s, "desktop", &d, &same, "other-chart").unwrap(),
        b"other"
    );
    assert_eq!(
        read(&mut s, "desktop", &d, &second, "data").unwrap(),
        b"one,two"
    );
    success(&mut s, "desktop", "complete", &d, b"false");
    add(&mut s, "later", b"0", &[aid]);
    let late = claim(&mut s, "later", "late");
    assert_eq!(
        read(&mut s, "later", &late, &first, "late-download").unwrap(),
        b"<svg/>"
    );
    assert_eq!(blobs(&dir).len(), 3);
}

#[test]
fn invalid_selections_and_non_success_fields_preserve_staging_until_corrected() {
    let (dir, _clock, mut s, a) = fixture();
    add(&mut s, "b", b"1", &[]);
    let b = claim(&mut s, "two", "b");
    let f = upload(&mut s, &a, "one", "first", "name", b"x");
    let duplicate = upload(&mut s, &a, "one", "second", "name", b"y");
    let other = upload(&mut s, &b, "two", "other", "other", b"z");
    let bad = Attachment {
        attachment_id: "missing".into(),
        ..f.clone()
    };
    for (i, files) in [vec![&f, &f], vec![&f, &duplicate], vec![&other], vec![&bad]]
        .into_iter()
        .enumerate()
    {
        assert!(matches!(
            deliver(&mut s, "one", &a, &format!("bad-{i}"), &files),
            Err(Error::Rejected(Rejection::UnavailableAttachment))
        ));
    }
    let failure = Outcome::Failure {
        reason: "retry".into(),
        help_request: None,
    };
    let split = Outcome::Split {
        tasks: vec![ProposedTask {
            id: "child".into(),
            name: None,
            task: NewTask {
                depends_on: vec![],
                scope: vec![],
                payload: b"true".to_vec(),
            },
            options: Default::default(),
        }],
    };
    for (key, outcome) in [("fail", &failure), ("split", &split)] {
        assert!(matches!(
            s.deliver_with(slave("one", key), &a.binding, outcome, &select(&a, &[&f])),
            Err(Error::Rejected(Rejection::InvalidDelivery))
        ));
    }
    assert_eq!(claim(&mut s, "one", "same"), a);
    assert_eq!(blobs(&dir).len(), 3);
    s.deliver_task(slave("one", "corrected"), &a.binding, &split)
        .unwrap();
    assert_eq!(blobs(&dir).len(), 1);
    let child = claim(&mut s, "one", "new");
    assert!(matches!(
        deliver(&mut s, "one", &child, "expired", &[&f]),
        Err(Error::Rejected(Rejection::UnavailableAttachment))
    ));
    s.deliver_task(slave("two", "failed"), &b.binding, &failure)
        .unwrap();
    assert!(blobs(&dir).is_empty());
}

#[test]
fn retained_references_do_not_grant_download_after_an_edge_change_or_through_a_successor() {
    let (dir, _clock, mut s, a) = fixture();
    let id = add(&mut s, "consumer", b"1", &[&a.binding.task_id]);
    add(&mut s, "indirect", b"2", &[&id]);
    let file = upload(&mut s, &a, "one", "out", "report", b"text");
    deliver(&mut s, "one", &a, "done", &[&file]).unwrap();
    let b = claim(&mut s, "two", "b");
    assert_eq!(read(&mut s, "two", &b, &file, "request").unwrap(), b"text");
    s.deliver_task(
        slave("two", "fail"),
        &b.binding,
        &Outcome::Failure {
            reason: "obsolete".into(),
            help_request: None,
        },
    )
    .unwrap();
    let job = s.start_maintenance("survey").unwrap().unwrap();
    let proposal = MaintenanceProposal {
        operations: vec![Operation::RemoveEdge {
            task_id: id,
            depends_on: a.binding.task_id,
        }],
        ..Default::default()
    };
    assert!(matches!(
        s.finish_maintenance(&job, Some(&proposal)).unwrap(),
        MaintenanceResult::Applied { .. }
    ));
    let retry = claim(&mut s, "two", "again");
    assert!(retry.input_attachments.is_empty());
    assert!(matches!(
        read(&mut s, "two", &retry, &file, "current"),
        Err(Error::Rejected(Rejection::UnavailableAttachment))
    ));
    assert!(matches!(
        read(&mut s, "two", &b, &file, "request"),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    success(&mut s, "two", "done", &retry, b"null");
    let indirect = claim(&mut s, "three", "indirect");
    assert!(indirect.input_attachments.is_empty());
    assert!(matches!(
        read(&mut s, "three", &indirect, &file, "indirect"),
        Err(Error::Rejected(Rejection::UnavailableAttachment))
    ));
    assert_eq!(blobs(&dir).len(), 1);
}

#[test]
fn delivery_rollback_keeps_private_uploads_and_does_not_release_the_child() {
    let (dir, clock, mut s, a) = fixture();
    let file = upload(&mut s, &a, "one", "file", "data", b"abc");
    let id = add(&mut s, "child", b"true", &[&a.binding.task_id]);
    drop(s);
    let db = dir.path().join("state.db");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='DeliverTask'
         BEGIN SELECT RAISE(ABORT,'storage unavailable'); END;",
        )
        .unwrap();
    let mut s = reopen(&dir, &clock);
    assert!(matches!(
        deliver(&mut s, "one", &a, "done", &[&file]),
        Err(Error::Database(_))
    ));
    assert_eq!(
        s.schedule("survey").unwrap().node(&id).unwrap().remaining,
        1
    );
    assert_eq!(blobs(&dir).len(), 1);
    drop(s);
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch("DROP TRIGGER fail")
        .unwrap();
    let mut s = reopen(&dir, &clock);
    let outcome = deliver(&mut s, "one", &a, "done", &[&file]).unwrap();
    drop(s);
    let mut s = reopen(&dir, &clock);
    assert_eq!(
        deliver(&mut s, "one", &a, "done", &[&file]).unwrap(),
        outcome
    );
    let b = claim(&mut s, "two", "b");
    assert_eq!(read(&mut s, "two", &b, &file, "download").unwrap(), b"abc");
}

#[test]
fn expiry_reclaims_unbound_files_and_denies_cross_project_reads() {
    let (dir, clock, mut s, a) = fixture();
    let f = upload(&mut s, &a, "one", "private", "private", b"abc");
    let other = Call {
        project: "other",
        ..admin("add")
    };
    s.add_task(
        other,
        &NewTask {
            depends_on: vec![],
            scope: vec![],
            payload: b"true".to_vec(),
        },
    )
    .unwrap();
    let caller = Call {
        project: "other",
        ..slave("one", "claim")
    };
    let Claim::Assigned(second) = s.claim_task(caller).unwrap() else {
        panic!()
    };
    assert!(matches!(
        s.download_attachment(caller, &second.binding, &f.attachment_id),
        Err(Error::Rejected(Rejection::UnavailableAttachment))
    ));
    clock.set(100);
    let retry = claim(&mut s, "one", "retry");
    assert_ne!(retry.binding.lease_id, a.binding.lease_id);
    assert!(blobs(&dir).is_empty());
}

#[test]
fn new_bindings_and_consumer_leases_wait_for_file_recovery_but_delivery_replays_work() {
    let (dir, clock, mut s, a) = fixture();
    let file = upload(&mut s, &a, "one", "stage", "chart", b"abc");
    let id = add(&mut s, "child", b"true", &[&a.binding.task_id]);
    drop(s);
    let database = dir.path().join("state.db");
    let mut s = clock.open(&database);
    assert!(matches!(
        deliver(&mut s, "one", &a, "deliver", &[&file]),
        Err(Error::StorageUnavailable)
    ));
    assert_eq!(
        s.schedule("survey").unwrap().node(&id).unwrap().remaining,
        1
    );
    s.enable_attachments(dir.path().join("files"), 1024)
        .unwrap();
    let receipt = deliver(&mut s, "one", &a, "deliver", &[&file]).unwrap();
    drop(s);
    let mut s = clock.open(&database);
    assert_eq!(
        deliver(&mut s, "one", &a, "deliver", &[&file]).unwrap(),
        receipt
    );
    assert!(matches!(
        s.claim_task(slave("two", "child")),
        Err(Error::StorageUnavailable)
    ));
    assert_eq!(
        s.schedule("survey").unwrap().next_ready(),
        Some(id.as_str())
    );
    assert_eq!(
        s.project_status(admin("verify")).unwrap().tasks[1].node_version,
        1
    );
    s.enable_attachments(dir.path().join("files"), 1024)
        .unwrap();
    let b = claim(&mut s, "two", "child");
    assert_eq!(b.binding.task_id, id);
    drop(s);
    let mut s = clock.open(&database);
    assert!(matches!(
        s.claim_task(slave("two", "child")),
        Err(Error::StorageUnavailable)
    ));
    s.enable_attachments(dir.path().join("files"), 1024)
        .unwrap();
    assert_eq!(claim(&mut s, "two", "child"), b);
    assert_eq!(read(&mut s, "two", &b, &file, "download").unwrap(), b"abc");
}

#[test]
fn a_truncated_file_prevents_commit_but_cannot_erase_a_success_receipt() {
    let (dir, _clock, mut s, a) = fixture();
    let file = upload(&mut s, &a, "one", "file", "chart", b"abc");
    let path = blobs(&dir).pop().unwrap();
    std::fs::write(&path, b"x").unwrap();
    assert!(matches!(
        deliver(&mut s, "one", &a, "submit", &[&file]),
        Err(Error::InconsistentStorage)
    ));
    assert_eq!(claim(&mut s, "one", "valid"), a);
    std::fs::write(&path, b"abc").unwrap();
    let receipt = deliver(&mut s, "one", &a, "submit", &[&file]).unwrap();
    std::fs::write(&path, b"x").unwrap();
    assert_eq!(
        deliver(&mut s, "one", &a, "submit", &[&file]).unwrap(),
        receipt
    );
}

#[test]
fn a_disabled_store_does_not_mask_lease_and_outcome_errors() {
    let clock = Clock::default();
    let mut s = clock.open(":memory:");
    add(&mut s, "task", b"0", &[]);
    let a = claim(&mut s, "one", "get");
    let extras = DeliveryExtras {
        attachment_ids: vec!["missing".into()],
        ..Default::default()
    };
    let failure = Outcome::Failure {
        reason: "retry".into(),
        help_request: None,
    };
    assert!(matches!(
        s.deliver_with(slave("one", "invalid"), &a.binding, &failure, &extras),
        Err(Error::Rejected(Rejection::InvalidDelivery))
    ));
    clock.set(100);
    assert!(matches!(
        s.deliver_with(slave("one", "late"), &a.binding, &failure, &extras),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    assert!(matches!(
        s.deliver_with(slave("one", "invalid"), &a.binding, &failure, &extras),
        Err(Error::Rejected(Rejection::InvalidDelivery))
    ));
}

#[test]
fn a_cleanup_error_cannot_undo_a_delivery_or_forward_indirect_files() {
    let (dir, clock, mut s, a) = fixture();
    let selected = upload(&mut s, &a, "one", "selected", "data", b"published");
    upload(&mut s, &a, "one", "other", "spare", b"unused");
    let id = add(&mut s, "direct", b"true", &[&a.binding.task_id]);
    add(&mut s, "indirect", b"true", &[&id]);
    drop(s);
    let db = dir.path().join("state.db");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER pause BEFORE DELETE ON attachments
         BEGIN SELECT RAISE(ABORT,'cleanup unavailable'); END;",
        )
        .unwrap();
    let mut s = reopen(&dir, &clock);
    let result = deliver(&mut s, "one", &a, "publish", &[&selected]).unwrap();
    assert_eq!(result.status, Status::Done);
    assert_eq!(blobs(&dir).len(), 2);
    drop(s);
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch("DROP TRIGGER pause")
        .unwrap();
    let mut s = reopen(&dir, &clock);
    assert_eq!(blobs(&dir).len(), 1);
    assert_eq!(
        deliver(&mut s, "one", &a, "publish", &[&selected]).unwrap(),
        result
    );
    let direct = claim(&mut s, "two", "direct");
    assert_eq!(
        read(&mut s, "two", &direct, &selected, "read").unwrap(),
        b"published"
    );
    success(&mut s, "two", "done", &direct, b"0");
    let indirect = claim(&mut s, "other", "indirect");
    assert!(indirect.input_attachments.is_empty());
    assert!(matches!(
        read(&mut s, "other", &indirect, &selected, "read"),
        Err(Error::Rejected(Rejection::UnavailableAttachment))
    ));
}

#[test]
fn replay_checks_the_deadline_without_a_poll_even_if_the_clock_is_corrected() {
    for restart in [false, true] {
        let (dir, clock, mut s, a) = fixture();
        let f = upload(&mut s, &a, "one", "file", "report", b"report");
        add(&mut s, "child", b"1", &[&a.binding.task_id]);
        deliver(&mut s, "one", &a, "send", &[&f]).unwrap();
        let b = claim(&mut s, "two", "child");
        assert_eq!(read(&mut s, "two", &b, &f, "download").unwrap(), b"report");
        if restart {
            drop(s);
            clock.set(99);
            s = reopen(&dir, &clock);
        }
        clock.set(100);
        assert!(matches!(
            read(&mut s, "two", &b, &f, "download"),
            Err(Error::Rejected(Rejection::LeaseLost))
        ));
        clock.set(1);
        drop(s);
        let mut s = reopen(&dir, &clock);
        assert!(matches!(
            read(&mut s, "two", &b, &f, "download"),
            Err(Error::Rejected(Rejection::LeaseLost))
        ));
        let fresh = claim(&mut s, "two", "retry");
        assert_eq!(read(&mut s, "two", &fresh, &f, "fresh").unwrap(), b"report");
    }
}

#[test]
fn missing_content_is_a_storage_error_even_for_a_recorded_download() {
    let (dir, _clock, mut s, a) = fixture();
    let f = upload(&mut s, &a, "one", "file", "report", b"report");
    add(&mut s, "child", b"1", &[&a.binding.task_id]);
    deliver(&mut s, "one", &a, "send", &[&f]).unwrap();
    let b = claim(&mut s, "two", "child");
    assert_eq!(read(&mut s, "two", &b, &f, "download").unwrap(), b"report");
    let path = blobs(&dir).pop().unwrap();
    std::fs::rename(&path, dir.path().join("removed")).unwrap();
    assert!(matches!(
        read(&mut s, "two", &b, &f, "download"),
        Err(Error::InconsistentStorage)
    ));
}
