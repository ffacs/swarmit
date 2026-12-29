mod common;

use std::{fs, io::Write};

use common::*;
use swarmit::{
    artifact::{self, Shared},
    schedule::Status,
    store::*,
};
use tokio_util::sync::CancellationToken;

fn setup() -> (tempfile::TempDir, Clock, Shared, Store) {
    let (dir, clock, shared, mut s) = unconfigured();
    s.enable_shared(shared.clone()).unwrap();
    (dir, clock, shared, s)
}

fn unconfigured() -> (tempfile::TempDir, Clock, Shared, Store) {
    let dir = tempfile::tempdir().unwrap();
    let shared = Shared::open(dir.path()).unwrap();
    let clock = Clock::default();
    let mut s = clock.open(":memory:");
    s.configure_project(
        "survey",
        &[Artifact {
            id: "counts".into(),
            kind: ArtifactKind::File,
            revision: None,
            uri: None,
        }],
    )
    .unwrap();
    (dir, clock, shared, s)
}

fn attempt(s: &mut Store, shared: &Shared, who: &str) -> (Assignment, DeliveryExtras) {
    s.add_task(
        admin(who),
        &NewTask {
            payload: b"true".to_vec(),
            depends_on: vec![],
            scope: vec![Grant {
                id: "counts".into(),
                access: Access::Write,
                paths: vec![],
            }],
        },
    )
    .unwrap();
    let a = claim(s, who, "claim");
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(who.as_bytes()).unwrap();
    let change = shared
        .stage_file("survey", &a.artifacts[0], file, &CancellationToken::new())
        .unwrap()
        .unwrap();
    let extras = DeliveryExtras {
        snapshot_id: Some(a.snapshot_id.clone()),
        artifacts: vec![change],
        ..Default::default()
    };
    (a, extras)
}

fn result() -> Outcome {
    Outcome::Success {
        outputs: b"null".to_vec(),
    }
}

fn check(
    s: &mut Store,
    call: Call<'_>,
    a: &Assignment,
    extras: &DeliveryExtras,
) -> Box<RevisionCheck> {
    let DeliveryPreflight::Verify(job) = s
        .begin_delivery(call, a.binding.clone(), result(), extras.clone())
        .unwrap()
    else {
        panic!("expected verification");
    };
    job
}

#[test]
fn malformed_outputs_are_rejected_before_io_and_storage_is_required() {
    let (_dir, _clock, shared, mut s) = unconfigured();
    let (a, extras) = attempt(&mut s, &shared, "one");
    let call = slave("one", "publish");
    let bad = slave("one", "malformed");
    let invalid = || Outcome::Success {
        outputs: vec![b'{'],
    };
    assert!(matches!(
        s.begin_delivery(call, a.binding.clone(), result(), extras.clone()),
        Err(Error::SharedUnavailable)
    ));
    s.enable_shared(shared).unwrap();
    assert!(matches!(
        s.begin_delivery(bad, a.binding.clone(), invalid(), extras.clone()),
        Err(Error::Rejected(Rejection::InvalidOutputs))
    ));
    let job = check(&mut s, call, &a, &extras);
    let receipt = s
        .commit_delivery(call, job.verify(&CancellationToken::new()))
        .unwrap();
    assert_eq!(
        s.deliver_with(call, &a.binding, &result(), &extras)
            .unwrap(),
        receipt
    );
    assert!(matches!(
        s.begin_delivery(bad, a.binding, invalid(), extras),
        Err(Error::Rejected(Rejection::InvalidOutputs))
    ));
}

fn path(extras: &DeliveryExtras) -> std::path::PathBuf {
    url::Url::parse(&extras.artifacts[0].uri)
        .unwrap()
        .to_file_path()
        .unwrap()
}

#[test]
fn concurrent_receipt_wins_over_failed_verification_and_missing_storage() {
    let (_dir, clock, shared, mut s) = setup();
    let (a, extras) = attempt(&mut s, &shared, "one");
    let call = slave("one", "submit");
    let parallel = check(&mut s, call, &a, &extras);
    let first = check(&mut s, call, &a, &extras);
    clock.set(80);
    s.renew_lease(slave("one", "keep"), &a.binding).unwrap();
    clock.set(100);
    let checked = std::thread::spawn(move || first.verify(&CancellationToken::new()))
        .join()
        .unwrap();
    let delivered = s.commit_delivery(call, checked).unwrap();
    assert_eq!(delivered.status, Status::Done);
    fs::remove_file(path(&extras)).unwrap();
    let failed = parallel.verify(&CancellationToken::new());
    assert_eq!(s.commit_delivery(call, failed).unwrap(), delivered);
    assert!(
        matches!(s.begin_delivery(call, a.binding.clone(), result(), extras.clone()),
        Ok(DeliveryPreflight::Complete(replay)) if replay == delivered)
    );
    assert!(matches!(
        s.begin_delivery(
            call,
            a.binding,
            Outcome::Success {
                outputs: b"null ".to_vec()
            },
            extras
        ),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
}

#[test]
fn invalid_revision_and_metadata_leave_receipts_and_a_live_lease() {
    let (_dir, _clock, shared, mut s) = setup();
    let (a, mut extras) = attempt(&mut s, &shared, "one");
    let call = slave("one", "missing");
    let staged = path(&extras);
    let saved = staged.with_extension("saved");
    fs::rename(&staged, &saved).unwrap();
    let invalid = check(&mut s, call, &a, &extras).verify(&CancellationToken::new());
    assert!(matches!(
        s.commit_delivery(call, invalid),
        Err(Error::Rejected(Rejection::InvalidRevision))
    ));
    fs::rename(saved, staged).unwrap();
    assert!(matches!(
        s.begin_delivery(call, a.binding.clone(), result(), extras.clone()),
        Err(Error::Rejected(Rejection::InvalidRevision))
    ));
    let bad = slave("one", "bad");
    extras.artifacts.push(extras.artifacts[0].clone());
    assert!(matches!(
        s.begin_delivery(bad, a.binding.clone(), result(), extras.clone()),
        Err(Error::Rejected(Rejection::InvalidRevision))
    ));
    extras.artifacts.pop();
    assert!(matches!(
        s.begin_delivery(bad, a.binding.clone(), result(), extras.clone()),
        Err(Error::Rejected(Rejection::RequestConflict))
    ));
    let fresh = slave("one", "correct");
    let good = check(&mut s, fresh, &a, &extras).verify(&CancellationToken::new());
    assert_eq!(s.commit_delivery(fresh, good).unwrap().status, Status::Done);
}

#[test]
fn verification_is_bound_to_the_original_request_holder_and_writer() {
    let (_dir, _clock, shared, mut s) = setup();
    let (a, extras) = attempt(&mut s, &shared, "one");
    let call = slave("one", "submit");
    assert!(matches!(
        s.deliver_with(call, &a.binding, &result(), &extras),
        Err(Error::SharedUnavailable)
    ));
    for other in [
        slave("two", "submit"),
        slave("one", "change"),
        admin("submit"),
    ] {
        let job = check(&mut s, call, &a, &extras).verify(&CancellationToken::new());
        assert!(matches!(
            s.commit_delivery(other, job),
            Err(Error::Forbidden)
        ));
    }
    let mut second = Store::open(":memory:").unwrap();
    second.enable_shared(shared).unwrap();
    let job = check(&mut s, call, &a, &extras).verify(&CancellationToken::new());
    assert!(matches!(
        second.commit_delivery(call, job),
        Err(Error::Forbidden)
    ));
    let cancel = CancellationToken::new();
    cancel.cancel();
    let aborted = check(&mut s, call, &a, &extras).verify(&cancel);
    assert!(matches!(
        s.commit_delivery(call, aborted),
        Err(Error::Artifact(artifact::Error::Cancelled))
    ));
    let good = check(&mut s, call, &a, &extras).verify(&CancellationToken::new());
    s.commit_delivery(call, good).unwrap();
}

#[test]
fn lease_and_write_base_are_rechecked_after_verification() {
    let (_dir, clock, shared, mut s) = setup();
    let (a, x) = attempt(&mut s, &shared, "one");
    let (b, y) = attempt(&mut s, &shared, "two");
    let (c, z) = attempt(&mut s, &shared, "three");
    let t = CancellationToken::new();
    let first = slave("one", "done");
    let second = slave("two", "done");
    let third = slave("three", "done");
    let good = check(&mut s, first, &a, &x).verify(&t);
    let stale = check(&mut s, second, &b, &y).verify(&t);
    let late = check(&mut s, third, &c, &z).verify(&t);
    let head = s
        .commit_delivery(first, good)
        .unwrap()
        .integrated_revision
        .unwrap();
    let conflict = s.commit_delivery(second, stale).unwrap();
    assert_eq!(conflict.status, Status::Pending);
    assert_eq!(conflict.integrated_revision, None);
    clock.set(100);
    assert!(matches!(
        s.commit_delivery(third, late),
        Err(Error::Rejected(Rejection::LeaseLost))
    ));
    let retry = claim(&mut s, "another", "next");
    assert_eq!(retry.snapshot_id, head);
    assert_eq!(
        retry.artifacts[0].base_revision.as_ref(),
        Some(&x.artifacts[0].result_revision)
    );
}

#[cfg(unix)]
#[test]
fn an_empty_mount_point_does_not_turn_an_outage_into_a_rejection() {
    let (root, _clock, shared, mut s) = setup();
    let (a, extras) = attempt(&mut s, &shared, "one");
    let call = slave("one", "publish");
    let job = check(&mut s, call, &a, &extras);
    let saved = tempfile::tempdir().unwrap();
    let moved = saved.path().join("disk");
    fs::rename(root.path(), &moved).unwrap();
    fs::create_dir(root.path()).unwrap();
    let failed = job.verify(&CancellationToken::new());
    assert!(matches!(
        s.commit_delivery(call, failed),
        Err(Error::Artifact(artifact::Error::Io(_)))
    ));
    fs::remove_dir(root.path()).unwrap();
    fs::rename(moved, root.path()).unwrap();
    let job = check(&mut s, call, &a, &extras);
    let ok = job.verify(&CancellationToken::new());
    assert_eq!(s.commit_delivery(call, ok).unwrap().status, Status::Done);
}
