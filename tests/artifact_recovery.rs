mod common;
#[path = "common/git.rs"]
mod git;

use common::*;
use std::{fs, path::PathBuf};
use swarmit::{
    artifact::{self, Shared},
    store::*,
};
use tokio_util::sync::CancellationToken;

fn location(uri: &str) -> PathBuf {
    url::Url::parse(uri).unwrap().to_file_path().unwrap()
}

fn task(access: Access) -> NewTask {
    NewTask {
        payload: b"true".to_vec(),
        depends_on: vec![],
        scope: vec![Grant {
            id: "responses".into(),
            access,
            paths: vec![],
        }],
    }
}

#[test]
fn restore_a_readers_old_pin_and_the_new_head_without_promoting_unpublished_files() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("state");
    let clock = Clock::default();
    let shared = Shared::open(&dir).unwrap();
    let token = CancellationToken::new();
    let input = dir.path().join("input");
    fs::write(&input, b"old").unwrap();
    let seed = shared
        .import_file("survey", "responses", &input, &token)
        .unwrap();
    let old = location(seed.uri.as_deref().unwrap());
    let mut s = clock.open(&db);
    s.configure_project("survey", std::slice::from_ref(&seed))
        .unwrap();
    s.enable_shared(shared.clone()).unwrap();
    s.add_task(admin("read"), &task(Access::Read)).unwrap();
    s.add_task(admin("write"), &task(Access::Write)).unwrap();
    let read = claim(&mut s, "reader", "claim");
    let write = claim(&mut s, "writer", "claim");
    let stage = |bytes: &[u8]| {
        fs::write(&input, bytes).unwrap();
        shared
            .stage_file(
                "survey",
                &write.artifacts[0],
                fs::File::open(&input).unwrap(),
                &token,
            )
            .unwrap()
            .unwrap()
    };
    let new = stage(b"new");
    let _private = stage(b"staged");
    let extras = DeliveryExtras {
        snapshot_id: Some(write.snapshot_id),
        artifacts: vec![new.clone()],
        ..Default::default()
    };
    let publish = slave("writer", "publish");
    let DeliveryPreflight::Verify(job) = s
        .begin_delivery(
            publish,
            write.binding,
            Outcome::Success {
                outputs: b"null".to_vec(),
            },
            extras,
        )
        .unwrap()
    else {
        panic!()
    };
    let head = s
        .commit_delivery(publish, job.verify(&token))
        .unwrap()
        .integrated_revision
        .unwrap();
    drop(s);

    let saved = dir.path().join("saved");
    fs::rename(&old, &saved).unwrap();
    let mut s = clock.open(&db);
    assert!(matches!(
        s.enable_shared(shared.clone()),
        Err(Error::RecoverArtifact {
            source: artifact::Error::MissingRevision,
            ..
        })
    ));
    fs::rename(&saved, &old).unwrap();
    s.enable_shared(shared.clone()).unwrap();
    assert_eq!(claim(&mut s, "reader", "claim"), read);
    s.add_task(admin("read-again"), &task(Access::Read))
        .unwrap();
    let next = claim(&mut s, "next", "claim");
    assert_eq!(next.snapshot_id, head);
    assert_eq!(next.artifacts[0].base_revision, Some(new.result_revision));
    drop(s);

    // Once the old assignment expires it is no longer needed for recovery.
    fs::remove_file(old).unwrap();
    let mut s = clock.open(&db);
    assert!(matches!(
        s.enable_shared(shared.clone()),
        Err(Error::RecoverArtifact {
            source: artifact::Error::MissingRevision,
            ..
        })
    ));
    clock.set(100);
    let current = location(&new.uri);
    fs::rename(&current, &saved).unwrap();
    fs::write(&current, b"bad").unwrap();
    assert!(matches!(
        s.enable_shared(shared.clone()),
        Err(Error::RecoverArtifact {
            source: artifact::Error::InvalidRevision,
            ..
        })
    ));
    fs::remove_file(&current).unwrap();
    fs::rename(saved, current).unwrap();
    s.enable_shared(shared).unwrap();
    assert_eq!(s.configure_project("survey", &[seed]).unwrap(), head);
    assert_eq!(claim(&mut s, "new-reader", "recover").snapshot_id, head);
}

#[test]
fn git_recovery_checks_empty_repositories_and_the_exact_retained_commit_across_projects() {
    let (dir, shared, pin) = git::backend(git2::ObjectFormat::Sha256);
    let db = dir.path().join("state");
    let mut s = Store::open(&db).unwrap();
    let token = CancellationToken::new();
    let empty = shared.import_git("other", "backend", None, &token).unwrap();
    s.configure_project("other", std::slice::from_ref(&empty))
        .unwrap();
    let seed = Artifact {
        id: pin.id,
        kind: pin.kind,
        revision: pin.base_revision,
        uri: pin.uri,
    };
    s.configure_project("library", std::slice::from_ref(&seed))
        .unwrap();
    drop(s);
    let mut s = Store::open(&db).unwrap();
    let bare = location(empty.uri.as_ref().unwrap());
    let moved = dir.path().join("restore");
    fs::rename(&bare, &moved).unwrap();
    assert!(
        matches!(s.enable_shared(shared.clone()),Err(Error::RecoverArtifact{project,..}) if project=="other")
    );
    fs::rename(moved, bare).unwrap();
    let repo = git::bare(seed.uri.as_ref().unwrap());
    let name = format!("refs/swarmit/revisions/{}", seed.revision.unwrap());
    let mut reference = repo.find_reference(&name).unwrap();
    let target = reference.target().unwrap();
    reference.delete().unwrap();
    assert!(
        matches!(s.enable_shared(shared.clone()),Err(Error::RecoverArtifact{project,id,..}) if project=="library" && id=="backend")
    );
    repo.reference(&name, target, false, "restore").unwrap();
    s.enable_shared(shared.clone()).unwrap();
    assert!(matches!(
        s.enable_shared(shared),
        Err(Error::SharedUnavailable)
    ));
}

#[test]
fn cancellation_and_invalid_seed_additions_leave_the_previous_snapshot_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let shared = Shared::open(&dir).unwrap();
    let mut s = Store::open(":memory:").unwrap();
    let initial = s.configure_project("survey", &[]).unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(matches!(
        s.enable_shared_with_cancel(shared.clone(), &cancel),
        Err(Error::Artifact(artifact::Error::Cancelled))
    ));
    s.enable_shared(shared.clone()).unwrap();
    let good = Artifact {
        id: "responses".into(),
        kind: ArtifactKind::File,
        revision: None,
        uri: None,
    };
    let wrong = shared
        .import_git("other", "backend", None, &CancellationToken::new())
        .unwrap();
    assert!(matches!(
        s.configure_project("survey", &[good.clone(), wrong]),
        Err(Error::RecoverArtifact { .. })
    ));
    assert_eq!(s.configure_project("survey", &[]).unwrap(), initial);
    assert!(matches!(
        s.add_task(admin("no"), &task(Access::Read)),
        Err(Error::Rejected(Rejection::InvalidScope))
    ));
    assert_ne!(s.configure_project("survey", &[good]).unwrap(), initial);
}

#[test]
fn shared_startup_can_correct_a_wrong_namespace_without_replacing_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let shared = Shared::open(&dir).unwrap();
    let db = dir.path().join("state");
    let token = CancellationToken::new();
    let import = |project| shared.import_git(project, "backend", None, &token).unwrap();
    let open = |seed| {
        Store::open_shared(
            &db,
            LeasePolicy::default(),
            &std::collections::BTreeMap::from([("survey".to_string(), vec![seed])]),
            shared.clone(),
            &token,
        )
    };
    assert!(matches!(
        open(import("wrong")),
        Err(Error::RecoverArtifact { .. })
    ));
    let seed = import("survey");
    let mut s = open(seed.clone()).unwrap();
    let head = s.configure_project("survey", &[]).unwrap();
    drop(s);
    assert_eq!(
        open(seed)
            .unwrap()
            .configure_project("survey", &[])
            .unwrap(),
        head
    );
}

#[test]
fn validate_source_arguments_and_the_mount_even_for_unpublished_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("mounted");
    fs::create_dir(&root).unwrap();
    let mut s = Store::open(":memory:").unwrap();
    s.enable_shared(Shared::open(&root).unwrap()).unwrap();
    let file = Artifact {
        id: "counts".into(),
        kind: ArtifactKind::File,
        revision: None,
        uri: None,
    };
    fs::rename(root, dir.path().join("offline")).unwrap();
    assert!(matches!(
        s.configure_project(" ", &[]),
        Err(Error::InvalidIdentity)
    ));
    assert!(matches!(
        s.configure_project("survey", &[file.clone(), file.clone()]),
        Err(Error::Rejected(Rejection::InvalidArtifact))
    ));
    assert!(matches!(
        s.configure_project("survey", &[file]),
        Err(Error::Artifact(artifact::Error::Io(_)))
    ));
    assert!(s.schedule("survey").is_none());
}

#[test]
fn cancelled_shared_startup_does_not_create_a_database_or_probe_a_missing_mount() {
    let root = tempfile::tempdir().unwrap();
    let shared = Shared::open(&root).unwrap();
    root.close().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("state");
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(matches!(
        Store::open_shared(
            &db,
            LeasePolicy::default(),
            &Default::default(),
            shared,
            &cancel
        ),
        Err(Error::Artifact(artifact::Error::Cancelled))
    ));
    assert!(!db.exists());
}
