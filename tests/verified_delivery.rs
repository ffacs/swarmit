mod common;
#[path = "common/git.rs"]
mod git;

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

#[test]
fn disjoint_parallel_git_writes_auto_merge_cleanly() {
    let src_dir = tempfile::tempdir().unwrap();
    let src = git::init(src_dir.path(), git2::ObjectFormat::Sha1);
    let mut backend_tree = src.treebuilder(None).unwrap();
    backend_tree
        .insert("api.rs", src.blob(b"pub fn v1() {}\n").unwrap(), 0o100644)
        .unwrap();
    let mut frontend_tree = src.treebuilder(None).unwrap();
    frontend_tree
        .insert("app.js", src.blob(b"console.log(1);\n").unwrap(), 0o100644)
        .unwrap();
    let mut root_tree = src.treebuilder(None).unwrap();
    root_tree
        .insert("backend", backend_tree.write().unwrap(), 0o040000)
        .unwrap();
    root_tree
        .insert("frontend", frontend_tree.write().unwrap(), 0o040000)
        .unwrap();
    let base_commit = git::commit(&src, root_tree.write().unwrap());

    let shared_dir = tempfile::tempdir().unwrap();
    let shared = Shared::open(shared_dir.path()).unwrap();
    let cancel = CancellationToken::new();
    let repo_seed = shared
        .import_git(
            "survey",
            "repo",
            Some((src_dir.path(), &base_commit.to_string())),
            &cancel,
        )
        .unwrap();
    let clock = Clock::default();
    let db_file2 = tempfile::NamedTempFile::new().unwrap();
    let mut s = clock.open(&db_file2);
    s.configure_project("survey", std::slice::from_ref(&repo_seed))
        .unwrap();
    s.enable_shared(shared.clone()).unwrap();

    let scope_a = vec![
        Grant {
            id: "repo".into(),
            access: Access::Read,
            paths: vec!["backend".into()],
        },
        Grant {
            id: "repo".into(),
            access: Access::Write,
            paths: vec!["backend".into()],
        },
    ];
    let scope_b = vec![
        Grant {
            id: "repo".into(),
            access: Access::Read,
            paths: vec!["frontend".into()],
        },
        Grant {
            id: "repo".into(),
            access: Access::Write,
            paths: vec!["frontend".into()],
        },
    ];
    let t_a = s
        .add_task(
            admin("add-a"),
            &NewTask {
                payload: b"\"backend\"".to_vec(),
                depends_on: vec![],
                scope: scope_a.clone(),
            },
        )
        .unwrap()
        .task_id;
    let t_b = s
        .add_task(
            admin("add-b"),
            &NewTask {
                payload: b"\"frontend\"".to_vec(),
                depends_on: vec![],
                scope: scope_b.clone(),
            },
        )
        .unwrap()
        .task_id;
    let t_c = s
        .add_task(
            admin("add-c"),
            &NewTask {
                payload: b"\"verify\"".to_vec(),
                depends_on: vec![t_a.clone(), t_b.clone()],
                scope: vec![Grant {
                    id: "repo".into(),
                    access: Access::Read,
                    paths: vec![],
                }],
            },
        )
        .unwrap()
        .task_id;

    let a = claim(&mut s, "worker-a", "claim-a");
    let b = claim(&mut s, "worker-b", "claim-b");
    assert_eq!(a.artifacts[0].base_revision, b.artifacts[0].base_revision);

    let scratch = tempfile::tempdir().unwrap();
    let ws_a = shared
        .checkout_git("survey", &a.artifacts[0], &scope_a, scratch.path(), &cancel)
        .unwrap();
    fs::write(ws_a.path().join("backend/api.rs"), b"pub fn v2() {}\n").unwrap();
    let change_a = shared
        .stage_git("survey", &a.artifacts[0], &scope_a, ws_a.path(), &cancel)
        .unwrap()
        .unwrap();

    let ws_b = shared
        .checkout_git("survey", &b.artifacts[0], &scope_b, scratch.path(), &cancel)
        .unwrap();
    fs::write(ws_b.path().join("frontend/app.js"), b"console.log(2);\n").unwrap();
    fs::write(
        ws_b.path().join("frontend/new.js"),
        b"export const x = 1;\n",
    )
    .unwrap();
    let change_b = shared
        .stage_git("survey", &b.artifacts[0], &scope_b, ws_b.path(), &cancel)
        .unwrap()
        .unwrap();

    let extras_a = DeliveryExtras {
        snapshot_id: Some(a.snapshot_id.clone()),
        artifacts: vec![change_a.clone()],
        ..Default::default()
    };
    let extras_b = DeliveryExtras {
        snapshot_id: Some(b.snapshot_id.clone()),
        artifacts: vec![change_b.clone()],
        ..Default::default()
    };

    let call_a = slave("worker-a", "deliver-a");
    let call_b = slave("worker-b", "deliver-b");
    let job_a = check(&mut s, call_a, &a, &extras_a).verify(&cancel);
    let job_b = check(&mut s, call_b, &b, &extras_b).verify(&cancel);

    let del_a = s.commit_delivery(call_a, job_a).unwrap();
    assert_eq!(del_a.status, Status::Done);

    // Worker B had the same base revision as Worker A, but modified disjoint paths.
    // Auto-merge should commit cleanly as DONE without wasting a retry.
    let del_b = s.commit_delivery(call_b, job_b).unwrap();
    assert_eq!(del_b.status, Status::Done);
    assert!(del_b.integrated_revision.is_some());

    // Replaying Worker B's original delivery request returns the exact same receipt.
    assert!(matches!(
        s.begin_delivery(call_b, b.binding.clone(), result(), extras_b.clone()),
        Ok(DeliveryPreflight::Complete(replay)) if replay == del_b
    ));

    // Task B's published artifact points to the merged commit (not B's pre-merge commit)
    // and records Worker A's commit as its integrated base_revision.
    let res_b = s.get_task_result(admin("res-b"), &t_b).unwrap();
    assert_eq!(res_b.artifacts.len(), 1);
    assert_eq!(
        res_b.artifacts[0].base_revision.as_deref(),
        Some(change_a.result_revision.as_str())
    );
    assert_ne!(res_b.artifacts[0].result_revision, change_b.result_revision);
    assert_eq!(
        res_b.artifacts[0].paths,
        vec!["frontend/app.js", "frontend/new.js"]
    );

    // Downstream task C sees BOTH Workers' edits in the merged commit!
    let c = claim(&mut s, "worker-c", "claim-c");
    assert_eq!(c.binding.task_id, t_c);
    assert_eq!(
        c.artifacts[0].base_revision.as_deref(),
        Some(res_b.artifacts[0].result_revision.as_str())
    );
    let ws_c = shared
        .checkout_git("survey", &c.artifacts[0], &c.scope, scratch.path(), &cancel)
        .unwrap();
    assert_eq!(
        fs::read_to_string(ws_c.path().join("backend/api.rs")).unwrap(),
        "pub fn v2() {}\n"
    );
    assert_eq!(
        fs::read_to_string(ws_c.path().join("frontend/app.js")).unwrap(),
        "console.log(2);\n"
    );
    assert_eq!(
        fs::read_to_string(ws_c.path().join("frontend/new.js")).unwrap(),
        "export const x = 1;\n"
    );

    // Recovery after restart verifies the retained 2-parent merge commit cleanly.
    drop(s);
    let mut projects = std::collections::BTreeMap::new();
    projects.insert("survey".into(), vec![repo_seed]);
    let _recovered = Store::open_shared(
        &db_file2,
        LeasePolicy::default(),
        &projects,
        shared,
        &cancel,
    )
    .unwrap();
}

#[test]
fn overlapping_and_structural_parallel_git_writes_still_conflict() {
    let src_dir = tempfile::tempdir().unwrap();
    let src = git::init(src_dir.path(), git2::ObjectFormat::Sha1);
    let base_commit = git::one_file(&src, "shared.txt", b"v0\n", 0o100644);

    let shared_dir = tempfile::tempdir().unwrap();
    let shared = Shared::open(shared_dir.path()).unwrap();
    let cancel = CancellationToken::new();
    let repo_seed = shared
        .import_git(
            "survey",
            "repo",
            Some((src_dir.path(), &base_commit.to_string())),
            &cancel,
        )
        .unwrap();

    let clock = Clock::default();
    let mut s = clock.open(":memory:");
    s.configure_project("survey", &[repo_seed]).unwrap();
    s.enable_shared(shared.clone()).unwrap();

    let full_scope = vec![
        Grant {
            id: "repo".into(),
            access: Access::Read,
            paths: vec![],
        },
        Grant {
            id: "repo".into(),
            access: Access::Write,
            paths: vec![],
        },
    ];
    for id in ["t1", "t2", "t3", "t4"] {
        s.add_task(
            admin(id),
            &NewTask {
                payload: b"null".to_vec(),
                depends_on: vec![],
                scope: full_scope.clone(),
            },
        )
        .unwrap();
    }

    // 1. Overlapping same-file edit must conflict and retry.
    let a = claim(&mut s, "w1", "c1");
    let b = claim(&mut s, "w2", "c2");
    let scratch = tempfile::tempdir().unwrap();
    let ws_a = shared
        .checkout_git(
            "survey",
            &a.artifacts[0],
            &full_scope,
            scratch.path(),
            &cancel,
        )
        .unwrap();
    fs::write(ws_a.path().join("shared.txt"), b"v1-a\n").unwrap();
    let change_a = shared
        .stage_git("survey", &a.artifacts[0], &full_scope, ws_a.path(), &cancel)
        .unwrap()
        .unwrap();
    let ws_b = shared
        .checkout_git(
            "survey",
            &b.artifacts[0],
            &full_scope,
            scratch.path(),
            &cancel,
        )
        .unwrap();
    fs::write(ws_b.path().join("shared.txt"), b"v1-b\n").unwrap();
    let change_b = shared
        .stage_git("survey", &b.artifacts[0], &full_scope, ws_b.path(), &cancel)
        .unwrap()
        .unwrap();

    let extras_a = DeliveryExtras {
        snapshot_id: Some(a.snapshot_id.clone()),
        artifacts: vec![change_a],
        ..Default::default()
    };
    let extras_b = DeliveryExtras {
        snapshot_id: Some(b.snapshot_id.clone()),
        artifacts: vec![change_b],
        ..Default::default()
    };
    let call_a = slave("w1", "d1");
    let call_b = slave("w2", "d2");
    let job_a = check(&mut s, call_a, &a, &extras_a).verify(&cancel);
    let job_b = check(&mut s, call_b, &b, &extras_b).verify(&cancel);
    assert_eq!(
        s.commit_delivery(call_a, job_a).unwrap().status,
        Status::Done
    );
    let conflict = s.commit_delivery(call_b, job_b).unwrap();
    assert_eq!(conflict.status, Status::Pending);
    assert_eq!(conflict.integrated_revision, None);

    // 2. File-vs-directory collision (`foo` file vs `foo/bar` file) must conflict.
    let c = claim(&mut s, "w3", "c3");
    let d = claim(&mut s, "w4", "c4");
    let ws_c = shared
        .checkout_git(
            "survey",
            &c.artifacts[0],
            &full_scope,
            scratch.path(),
            &cancel,
        )
        .unwrap();
    fs::write(ws_c.path().join("foo"), b"file\n").unwrap();
    let change_c = shared
        .stage_git("survey", &c.artifacts[0], &full_scope, ws_c.path(), &cancel)
        .unwrap()
        .unwrap();
    let ws_d = shared
        .checkout_git(
            "survey",
            &d.artifacts[0],
            &full_scope,
            scratch.path(),
            &cancel,
        )
        .unwrap();
    fs::create_dir(ws_d.path().join("foo")).unwrap();
    fs::write(ws_d.path().join("foo/bar"), b"nested\n").unwrap();
    let change_d = shared
        .stage_git("survey", &d.artifacts[0], &full_scope, ws_d.path(), &cancel)
        .unwrap()
        .unwrap();
    let extras_c = DeliveryExtras {
        snapshot_id: Some(c.snapshot_id.clone()),
        artifacts: vec![change_c],
        ..Default::default()
    };
    let extras_d = DeliveryExtras {
        snapshot_id: Some(d.snapshot_id.clone()),
        artifacts: vec![change_d],
        ..Default::default()
    };
    let call_c = slave("w3", "d3");
    let call_d = slave("w4", "d4");
    let job_c = check(&mut s, call_c, &c, &extras_c).verify(&cancel);
    let job_d = check(&mut s, call_d, &d, &extras_d).verify(&cancel);
    assert_eq!(
        s.commit_delivery(call_c, job_c).unwrap().status,
        Status::Done
    );
    let structural_conflict = s.commit_delivery(call_d, job_d).unwrap();
    assert_eq!(structural_conflict.status, Status::Pending);
    assert_eq!(structural_conflict.integrated_revision, None);
}
