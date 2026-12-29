#[path = "common/git.rs"]
mod fixture;
use fixture::*;
use git2::{ObjectFormat, Oid, Signature};
use std::fs::{self, File};
use swarmit::{
    artifact::{Error, Shared},
    store::{Access::*, ArtifactChange, ArtifactKind, PinnedArtifact},
};
use tokio_util::sync::CancellationToken;

#[test]
fn file_results_must_be_real_complete_revisions_in_the_assigned_namespace() {
    let root = tempfile::tempdir().unwrap();
    let shared = Shared::open(&root).unwrap();
    let token = CancellationToken::new();
    let source = tempfile::NamedTempFile::new().unwrap();
    let pin = PinnedArtifact {
        id: "backend".into(),
        kind: ArtifactKind::File,
        base_revision: None,
        uri: None,
    };
    let scope = [grant(Write, &[])];
    let change = shared
        .stage_file("library", &pin, File::open(&source).unwrap(), &token)
        .unwrap()
        .unwrap();
    let verify = |project: &str, scope: &[_], item: &_| {
        shared.verify_change(project, &pin, scope, item, &token)
    };
    verify("library", &scope, &change).unwrap();
    for wrong in [grant(Read, &[]), grant(Write, &["part"])] {
        assert!(matches!(
            verify("library", &[wrong], &change),
            Err(Error::InvalidScope)
        ));
    }
    assert!(matches!(
        verify("other", &scope, &change),
        Err(Error::InvalidRevision)
    ));
    let mut altered = change.clone();
    altered.id = "other".into();
    assert!(matches!(
        verify("library", &scope, &altered),
        Err(Error::InvalidScope)
    ));
    altered = change.clone();
    altered.base_revision = Some("wrong".into());
    assert!(matches!(
        verify("library", &scope, &altered),
        Err(Error::InvalidRevision)
    ));
    altered.base_revision = Some(change.result_revision.clone());
    let published = PinnedArtifact {
        base_revision: altered.base_revision.clone(),
        uri: Some(change.uri.clone()),
        ..pin.clone()
    };
    assert!(matches!(
        shared.verify_change("library", &published, &scope, &altered, &token),
        Err(Error::InvalidRevision)
    ));
    altered = change.clone();
    altered.paths.push("x".into());
    assert!(matches!(
        verify("library", &scope, &altered),
        Err(Error::InvalidScope)
    ));
    altered = change.clone();
    altered.uri = "file:///other".into();
    assert!(matches!(
        verify("library", &scope, &altered),
        Err(Error::InvalidRevision)
    ));
    let location = url::Url::parse(&change.uri)
        .unwrap()
        .to_file_path()
        .unwrap();
    fs::remove_file(&location).unwrap();
    assert!(matches!(
        verify("library", &scope, &change),
        Err(Error::MissingRevision)
    ));
    fs::write(location, b"wrong bytes").unwrap();
    assert!(matches!(
        verify("library", &scope, &change),
        Err(Error::InvalidRevision)
    ));
}

#[test]
fn master_reconstructs_the_diff_including_the_old_side_of_a_move() {
    let (_root, shared, pin) = backend(ObjectFormat::Sha256);
    let token = CancellationToken::new();
    let work = tempfile::tempdir().unwrap();
    let full = [grant(Read, &[]), grant(Write, &[])];
    let worker = shared
        .checkout_git("library", &pin, &full, work.path(), &token)
        .unwrap();
    fs::rename(worker.path().join("api-key"), worker.path().join("api/new")).unwrap();
    let mut change = shared
        .stage_git("library", &pin, &full, worker.path(), &token)
        .unwrap()
        .unwrap();
    let verify = |scope: &[_], item: &_| shared.verify_change("library", &pin, scope, item, &token);
    verify(&full, &change).unwrap();
    change.paths.reverse();
    verify(
        &[grant(Write, &["api"]), grant(Write, &["api-key"])],
        &change,
    )
    .unwrap();
    for paths in [
        vec!["api/new"],
        vec!["api/new", "api/new"],
        vec!["api/new", "api/new", "api-key"],
        vec![],
        vec!["api-key", "api/new", "other"],
    ] {
        change.paths = paths.into_iter().map(String::from).collect();
        assert!(matches!(
            verify(&full, &change),
            Err(Error::InvalidRevision)
        ));
        assert!(matches!(
            verify(&[grant(Write, &["api"])], &change),
            Err(Error::InvalidScope)
        ));
    }
    let other = ArtifactChange {
        uri: "file:///another".into(),
        ..change.clone()
    };
    assert!(matches!(verify(&full, &other), Err(Error::InvalidRevision)));
    token.cancel();
    assert!(matches!(verify(&full, &change), Err(Error::Cancelled)));
}

#[test]
fn revision_must_be_retained_and_have_exactly_the_assigned_parent_and_real_changes() {
    let (_root, shared, pin) = backend(ObjectFormat::Sha1);
    let uri = pin.uri.as_deref().unwrap();
    let repo = bare(uri);
    let base = repo
        .find_commit(Oid::from_str(pin.base_revision.as_ref().unwrap()).unwrap())
        .unwrap();
    let token = CancellationToken::new();
    let identity = Signature::now("Stager", "test@example.test").unwrap();
    let mut edited = repo.treebuilder(Some(&base.tree().unwrap())).unwrap();
    edited
        .insert("extra", repo.blob(b"body").unwrap(), 0o100644)
        .unwrap();
    let result = repo.find_tree(edited.write().unwrap()).unwrap();
    let make = |parents: &[&git2::Commit], tree: &git2::Tree| {
        let oid = repo
            .commit(None, &identity, &identity, "staged", tree, parents)
            .unwrap();
        repo.reference(
            &format!("refs/swarmit/revisions/{oid}"),
            oid,
            false,
            "candidate",
        )
        .unwrap();
        repo.find_commit(oid).unwrap()
    };
    let check = |id: Oid, paths: &[&str]| {
        shared.verify_change(
            "library",
            &pin,
            &[grant(Write, &[])],
            &ArtifactChange {
                id: pin.id.clone(),
                uri: uri.into(),
                base_revision: pin.base_revision.clone(),
                result_revision: id.to_string(),
                paths: paths.iter().map(|s| s.to_string()).collect(),
            },
            &token,
        )
    };
    let root = make(&[], &result);
    let normal = make(&[&base], &result);
    check(normal.id(), &["extra"]).unwrap();
    let unrelated = make(&[&root], &result);
    let merge = make(&[&base, &root], &result);
    for commit in [root, unrelated, merge] {
        assert!(matches!(
            check(commit.id(), &["extra"]),
            Err(Error::InvalidRevision)
        ));
    }
    let empty = make(&[&base], &base.tree().unwrap());
    assert!(matches!(
        check(empty.id(), &[]),
        Err(Error::InvalidRevision)
    ));
    let mut reference = repo
        .find_reference(&format!("refs/swarmit/revisions/{}", normal.id()))
        .unwrap();
    reference.delete().unwrap();
    assert!(matches!(
        check(normal.id(), &["extra"]),
        Err(Error::MissingRevision)
    ));
    repo.reference("refs/heads/movable", normal.id(), false, "other")
        .unwrap();
    repo.reference_symbolic(
        &format!("refs/swarmit/revisions/{}", normal.id()),
        "refs/heads/movable",
        false,
        "alias",
    )
    .unwrap();
    assert!(matches!(
        check(normal.id(), &["extra"]),
        Err(Error::InvalidRevision)
    ));
}

#[test]
fn first_creation_has_no_parent_and_is_rechecked_after_storage_changes() {
    let root = tempfile::tempdir().unwrap();
    let shared = Shared::open(&root).unwrap();
    let token = CancellationToken::new();
    let pin = as_pin(
        shared
            .import_git("library", "backend", None, &token)
            .unwrap(),
    );
    let work = tempfile::tempdir().unwrap();
    let scope = [grant(Write, &["api"])];
    let worker = shared
        .checkout_git("library", &pin, &scope, work.path(), &token)
        .unwrap();
    fs::write(worker.path().join("api"), b"first").unwrap();
    let change = shared
        .stage_git("library", &pin, &scope, worker.path(), &token)
        .unwrap()
        .unwrap();
    let check = || shared.verify_change("library", &pin, &scope, &change, &token);
    check().unwrap();
    let repo = bare(&change.uri);
    {
        let first = repo
            .find_commit(Oid::from_str(&change.result_revision).unwrap())
            .unwrap();
        let tree = repo
            .find_tree(repo.treebuilder(None).unwrap().write().unwrap())
            .unwrap();
        let identity = Signature::now("Stager", "test@example.test").unwrap();
        for parents in [vec![], vec![&first]] {
            let oid = repo
                .commit(None, &identity, &identity, "empty", &tree, &parents)
                .unwrap();
            repo.reference(
                &format!("refs/swarmit/revisions/{oid}"),
                oid,
                false,
                "candidate",
            )
            .unwrap();
            let empty = ArtifactChange {
                result_revision: oid.to_string(),
                paths: vec![],
                ..change.clone()
            };
            assert!(matches!(
                shared.verify_change("library", &pin, &scope, &empty, &token),
                Err(Error::InvalidRevision)
            ));
        }
    }
    let key = Oid::hash_object(git2::ObjectType::Blob, b"first")
        .unwrap()
        .to_string();
    let blob = repo.path().join("objects").join(&key[..2]).join(&key[2..]);
    drop(repo);
    fs::remove_file(blob).unwrap();
    assert!(matches!(check(), Err(Error::MissingRevision)));
}
