mod common;
#[path = "common/files.rs"]
mod files;

use common::*;
use files::*;
use std::fs;
use swarmit::store::*;

#[test]
fn replay_is_independent_of_chunk_boundaries_and_survives_restart() {
    let (dir, clock, mut s, a) = fixture();
    let h = header(&a, "same.svg", b"hello");
    let call = slave("one", "upload");
    let first = send(&mut s, call, h.clone(), &[b"he", b"", b"llo"]).unwrap();
    assert_eq!(first.name, h.name);
    assert_eq!(first.size_bytes, 5);
    assert_eq!(first.sha256, h.sha256);
    let files = blobs(&dir);
    assert_eq!(files.len(), 1);
    assert_ne!(files[0].file_name().unwrap(), "same.svg");
    assert!(!files[0].to_string_lossy().contains(&first.attachment_id));
    assert_eq!(fs::read(&files[0]).unwrap(), b"hello");
    drop(s);
    let mut s = reopen(&dir, &clock);
    let mut repeated = s.begin_upload(call, h.clone()).unwrap();
    assert!(repeated.is_replay());
    repeated.write_chunk(b"hello").unwrap();
    assert_eq!(blobs(&dir), files);
    assert_eq!(
        s.commit_upload(call, repeated.finish().unwrap()).unwrap(),
        first
    );
    for changed in [
        header(&a, "new.svg", b"hello"),
        header(&a, "same.svg", b"other"),
    ] {
        assert!(matches!(
            send(&mut s, call, changed, &[b"hello"]),
            Err(Error::Rejected(Rejection::RequestConflict))
        ));
    }
    assert!(matches!(
        send(&mut s, call, h.clone(), &[b"helpa"]),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    assert_eq!(blobs(&dir), files);
    success(&mut s, "one", "done", &a, b"null");
    assert!(matches!(
        send(&mut s, call, h, &[b"hello"]),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    drop(s);
    let _s = reopen(&dir, &clock);
    assert!(blobs(&dir).is_empty());
}

#[test]
fn only_one_file_survives_concurrent_copies_of_a_request() {
    let (dir, _clock, mut s, a) = fixture();
    let h = header(&a, "raw", b"hello");
    let call = slave("one", "parallel");
    let mut first = s.begin_upload(call, h.clone()).unwrap();
    let mut second = s.begin_upload(call, h).unwrap();
    assert!(!first.is_replay() && !second.is_replay());
    first.write_chunk(b"hello").unwrap();
    second.write_chunk(b"h").unwrap();
    second.write_chunk(b"ello").unwrap();
    let second = second.finish().unwrap();
    assert_eq!(blobs(&dir).len(), 2);
    let kept = s.commit_upload(call, first.finish().unwrap()).unwrap();
    assert_eq!(s.commit_upload(call, second).unwrap(), kept);
    assert_eq!(blobs(&dir).len(), 1);
}

#[test]
fn interruption_size_digest_name_and_identity_failures_are_private() {
    let (dir, _clock, mut s, a) = fixture();
    let call = slave("one", "request");
    for name in ["", " ", ".", "..", "/abs", "a/b", "a\\b", "a\0b"] {
        assert!(matches!(
            s.begin_upload(call, header(&a, name, b"x")),
            Err(Error::Rejected(Rejection::InvalidAttachment))
        ));
    }
    assert!(matches!(
        s.begin_upload(call, header(&a, "large", &[0; 1025])),
        Err(Error::Rejected(Rejection::AttachmentTooLarge))
    ));
    let h = header(&a, "binary", b"abc");
    assert!(matches!(
        s.begin_upload(slave("other", "request"), h.clone()),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    assert!(matches!(
        s.begin_upload(admin("request"), h.clone()),
        Err(Error::Forbidden)
    ));
    let mut u = s.begin_upload(call, h.clone()).unwrap();
    u.write_chunk(b"a").unwrap();
    assert_eq!(blobs(&dir).len(), 1);
    drop(u);
    assert!(blobs(&dir).is_empty());
    assert!(matches!(
        send(&mut s, call, h.clone(), &[b"a"]),
        Err(Error::Rejected(Rejection::InvalidAttachment))
    ));
    assert!(matches!(
        send(&mut s, call, h.clone(), &[b"aa", b"bc"]),
        Err(Error::Rejected(Rejection::InvalidAttachment))
    ));
    assert!(matches!(
        send(&mut s, call, h.clone(), &[b"xyz"]),
        Err(Error::Rejected(Rejection::InvalidAttachment))
    ));
    assert!(blobs(&dir).is_empty());
    assert!(matches!(
        send(&mut s, call, h.clone(), &[b"abc"]),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    let mut u = s.begin_upload(slave("one", "new"), h.clone()).unwrap();
    u.write_chunk(b"abc").unwrap();
    assert!(matches!(
        s.commit_upload(slave("other", "new"), u.finish().unwrap()),
        Err(Error::Forbidden)
    ));
    assert!(blobs(&dir).is_empty());
    send(&mut s, slave("one", "fresh"), h, &[b"abc"]).unwrap();
    send(&mut s, slave("one", "empty"), header(&a, "empty", b""), &[]).unwrap();
    assert_eq!(blobs(&dir).len(), 2);
}

#[test]
fn transfer_does_not_extend_a_lease_and_finalization_rechecks_it() {
    let (dir, clock, mut s, a) = fixture();
    let call = slave("one", "late");
    let mut u = s.begin_upload(call, header(&a, "out", b"abc")).unwrap();
    u.write_chunk(b"a").unwrap();
    clock.set(99);
    s.check_transfer(call, &a.binding).unwrap();
    u.write_chunk(b"bc").unwrap();
    let ready = u.finish().unwrap();
    clock.set(100);
    assert!(matches!(
        s.commit_upload(call, ready),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    assert!(blobs(&dir).is_empty());
    let retry = claim(&mut s, "two", "claim");
    assert_ne!(retry.binding.lease_id, a.binding.lease_id);
    assert_eq!(retry.binding.task_id, a.binding.task_id);
}

#[test]
fn startup_removes_generated_orphans_but_preserves_other_names_and_live_staging() {
    let (dir, clock, mut s, a) = fixture();
    let h = header(&a, "a", b"abc");
    let call = slave("one", "upload");
    let good = send(&mut s, call, h.clone(), &[b"abc"]).unwrap();
    let folder = area(dir.path());
    let orphan = folder.join(format!("{}.blob", uuid::Uuid::new_v4()));
    let unrelated = folder.join("note.txt");
    fs::write(&orphan, b"partial").unwrap();
    fs::write(&unrelated, b"mine").unwrap();
    drop(s);
    let mut s = reopen(&dir, &clock);
    assert_eq!(send(&mut s, call, h, &[b"abc"]).unwrap(), good);
    assert!(!orphan.exists());
    assert_eq!(fs::read(unrelated).unwrap(), b"mine");
    let saved = blobs(&dir).pop().unwrap();
    drop(s);
    fs::write(saved, b"truncated").unwrap();
    let mut s = clock.open(dir.path().join("state.db"));
    assert!(matches!(
        s.enable_attachments(dir.path().join("files"), 1024),
        Err(Error::InconsistentStorage)
    ));
}

#[test]
fn failed_receipt_discards_the_durable_file_and_allows_a_fresh_transfer() {
    let (dir, clock, s, a) = fixture();
    drop(s);
    let file = dir.path().join("state.db");
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts WHEN NEW.method='UploadAttachment'
         BEGIN SELECT RAISE(ABORT,'storage unavailable'); END;",
        )
        .unwrap();
    let mut s = reopen(&dir, &clock);
    let call = slave("one", "upload");
    let h = header(&a, "a", b"abc");
    assert!(matches!(
        send(&mut s, call, h.clone(), &[b"abc"]),
        Err(Error::Database(_))
    ));
    assert!(blobs(&dir).is_empty());
    drop(s);
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch("DROP TRIGGER fail")
        .unwrap();
    let mut s = reopen(&dir, &clock);
    send(&mut s, call, h, &[b"abc"]).unwrap();
    assert_eq!(blobs(&dir).len(), 1);
}

#[test]
fn both_accepted_and_rejected_receipts_bound_the_replayed_byte_count() {
    let (dir, clock, mut s, a) = fixture();
    let ok = slave("one", "good");
    let bad = slave("one", "rejected");
    let h = header(&a, "result", b"abc");
    let original = send(&mut s, ok, h.clone(), &[b"abc"]).unwrap();
    assert!(matches!(
        send(&mut s, bad, h.clone(), &[b"xyz"]),
        Err(Error::Rejected(Rejection::InvalidAttachment))
    ));
    drop(s);
    let mut s = clock.open(dir.path().join("state.db"));
    s.enable_attachments(dir.path().join("files"), 1).unwrap();
    for call in [ok, bad] {
        let huge = UploadHeader {
            size_bytes: u64::MAX,
            ..h.clone()
        };
        assert!(matches!(
            s.begin_upload(call, huge),
            Err(Error::Rejected(Rejection::RequestConflict))
        ));
    }
    assert_eq!(
        send(&mut s, ok, h.clone(), &[b"a", b"bc"]).unwrap(),
        original
    );
    assert!(matches!(
        send(&mut s, bad, h.clone(), &[b"xyz"]),
        Err(Error::Rejected(Rejection::InvalidAttachment))
    ));
    assert!(matches!(
        s.begin_upload(slave("one", "new"), h),
        Err(Error::Rejected(Rejection::AttachmentTooLarge))
    ));
    assert_eq!(blobs(&dir).len(), 1);
}

#[test]
fn active_transfers_keep_exclusive_storage_ownership_across_a_writer_restart() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::default();
    let root = dir.path().join("master/nested/files");
    let file = dir.path().join("db");
    let mut s = clock.open(&file);
    s.enable_attachments(&root, 1024).unwrap();
    add(&mut s, "task", b"true", &[]);
    let a = claim(&mut s, "one", "claim");
    let mut transfer = s
        .begin_upload(slave("one", "upload"), header(&a, "abc", b"abc"))
        .unwrap();
    transfer.write_chunk(b"a").unwrap();
    drop(s);
    let mut s = clock.open(&file);
    assert!(matches!(
        s.enable_attachments(&root, 1024),
        Err(Error::StorageUnavailable)
    ));
    drop(transfer);
    s.enable_attachments(&root, 1024).unwrap();
    send(
        &mut s,
        slave("one", "upload"),
        header(&a, "abc", b"abc"),
        &[b"abc"],
    )
    .unwrap();
}

#[test]
fn recovery_validates_retained_files_before_removing_any_metadata() {
    let (dir, clock, mut s, a) = fixture();
    send(
        &mut s,
        slave("one", "first"),
        header(&a, "first", b"first"),
        &[b"first"],
    )
    .unwrap();
    clock.set(50);
    add(&mut s, "second", b"true", &[]);
    let b = claim(&mut s, "two", "claim");
    send(
        &mut s,
        slave("two", "second"),
        header(&b, "second", b"second"),
        &[b"second"],
    )
    .unwrap();
    drop(s);
    clock.set(100);
    let file = dir.path().join("state.db");
    let mut s = clock.open(&file);
    assert!(matches!(
        s.enable_attachments(dir.path().join("wrong"), 1024),
        Err(Error::InconsistentStorage)
    ));
    drop(s);
    let count = || {
        rusqlite::Connection::open(&file)
            .unwrap()
            .query_row("SELECT count(*) FROM attachments", [], |r| {
                r.get::<_, u64>(0)
            })
            .unwrap()
    };
    assert_eq!(count(), 2);
    assert_eq!(blobs(&dir).len(), 2);
    drop(reopen(&dir, &clock));
    assert_eq!(count(), 1);
    assert_eq!(blobs(&dir).len(), 1);
}

#[test]
fn incomplete_storage_rolls_back_lease_expiry_and_project_enrollment_together() {
    let (dir, _clock, mut s, a) = fixture();
    let db = dir.path().join("state.db");
    let root = dir.path().join("files");
    let upload = send(
        &mut s,
        slave("one", "upload"),
        header(&a, "final", b"keep"),
        &[b"keep"],
    )
    .unwrap();
    s.deliver_with(
        slave("one", "delivery"),
        &a.binding,
        &Outcome::Success {
            outputs: b"null".to_vec(),
        },
        &DeliveryExtras {
            attachment_ids: vec![upload.attachment_id],
            ..Default::default()
        },
    )
    .unwrap();
    add(&mut s, "next", b"false", &[]);
    let live = claim(&mut s, "two", "claim");
    let file = blobs(&dir).pop().unwrap();
    drop(s);
    fs::write(&file, b"bad").unwrap();
    let projects =
        std::collections::BTreeMap::from([("survey".to_owned(), vec![]), ("new".into(), vec![])]);
    let open = || {
        Store::open_master(
            &db,
            LeasePolicy::default(),
            &projects,
            None,
            (&root, 1024),
            &tokio_util::sync::CancellationToken::new(),
        )
    };
    assert!(matches!(open(), Err(Error::InconsistentStorage)));
    {
        let db = rusqlite::Connection::open(&db).unwrap();
        let (time, count, active): (i64, u32, bool) = db
            .query_row(
                "SELECT observed_at, (SELECT COUNT(*) FROM projects),
             (SELECT ended_at IS NULL FROM attempts WHERE lease_id=?1) FROM master_clock",
                [&live.binding.lease_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!((time, count, active), (0, 1, true));
    }
    fs::write(file, b"keep").unwrap();
    let mut store = open().unwrap();
    assert!(store.schedule("new").is_some());
    let retry = claim(&mut store, "three", "retry");
    assert_eq!(retry.binding.task_id, live.binding.task_id);
    assert_ne!(retry.binding.lease_id, live.binding.lease_id);
}
