use std::{
    fs::{self, File},
    path::PathBuf,
};
use swarmit::{
    artifact::{Error, Shared},
    store::{Artifact, ArtifactKind, PinnedArtifact},
};
use tokio_util::sync::CancellationToken;

fn pin(seed: Artifact) -> PinnedArtifact {
    PinnedArtifact {
        id: seed.id,
        kind: seed.kind,
        base_revision: seed.revision,
        uri: seed.uri,
    }
}

fn stored(a: &PinnedArtifact) -> PathBuf {
    url::Url::parse(a.uri.as_deref().unwrap())
        .unwrap()
        .to_file_path()
        .unwrap()
}

#[test]
fn mutable_seeds_and_editable_checkouts_never_alias_a_published_revision() {
    let root = tempfile::Builder::new()
        .prefix("swarm it #?")
        .tempdir()
        .unwrap();
    let local = tempfile::tempdir().unwrap();
    let shared = Shared::open(&root).unwrap();
    let src = local.path().join("seed");
    let edit = local.path().join("edit");
    let input = local.path().join("read");
    let token = CancellationToken::new();
    fs::write(&src, b"abc").unwrap();
    let base = pin(shared
        .import_file("survey", "counts", &src, &token)
        .unwrap());
    assert_eq!(base.kind, ArtifactKind::File);
    assert_eq!(
        base.base_revision.as_deref(),
        Some("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
    );
    assert!(base.uri.as_ref().unwrap().contains("%20"));
    assert!(stored(&base).metadata().unwrap().permissions().readonly());
    fs::write(&src, b"source edited").unwrap();
    shared
        .checkout_file("survey", &base, &edit, true, &token)
        .unwrap();
    assert_eq!(fs::read(&edit).unwrap(), b"abc");
    assert!(
        shared
            .stage_file("survey", &base, File::open(&edit).unwrap(), &token)
            .unwrap()
            .is_none()
    );
    let content = vec![0xff; 250_000];
    fs::write(&edit, &content).unwrap();
    let change = shared
        .stage_file("survey", &base, File::open(&edit).unwrap(), &token)
        .unwrap()
        .unwrap();
    assert_eq!(change.base_revision, base.base_revision);
    assert_ne!(Some(&change.result_revision), base.base_revision.as_ref());
    assert!(change.paths.is_empty());
    drop(shared);
    let recovered = Shared::open(&root).unwrap();
    recovered
        .verify_file(
            "survey",
            "counts",
            &change.result_revision,
            &change.uri,
            &token,
        )
        .unwrap();
    recovered
        .checkout_file("survey", &base, &input, false, &token)
        .unwrap();
    assert_eq!(fs::read(&input).unwrap(), b"abc");
    assert!(input.metadata().unwrap().permissions().readonly());
    let new_pin = PinnedArtifact {
        base_revision: Some(change.result_revision),
        uri: Some(change.uri),
        ..base
    };
    assert!(
        recovered
            .checkout_file("survey", &new_pin, &input, true, &token)
            .is_err()
    );
    assert_eq!(fs::read(&input).unwrap(), b"abc");
    fs::remove_file(&edit).unwrap();
    recovered
        .checkout_file("survey", &new_pin, &edit, true, &token)
        .unwrap();
    assert_eq!(fs::read(&edit).unwrap(), content);
}

#[test]
fn simultaneous_first_writers_deduplicate_equal_bytes_without_overwriting_other_results() {
    let root = tempfile::tempdir().unwrap();
    let storage = Shared::open(&root).unwrap();
    let a = tempfile::NamedTempFile::new().unwrap();
    let b = tempfile::NamedTempFile::new().unwrap();
    fs::write(&a, "other").unwrap();
    let empty = PinnedArtifact {
        id: "new".into(),
        kind: ArtifactKind::File,
        base_revision: None,
        uri: None,
    };
    let token = CancellationToken::new();
    let barrier = std::sync::Barrier::new(12);
    let revisions = std::thread::scope(|scope| {
        let tasks = (0..12)
            .map(|i| {
                let path = if i % 2 == 0 { a.path() } else { b.path() };
                let (barrier, storage, empty, token) = (&barrier, &storage, &empty, &token);
                scope.spawn(move || {
                    barrier.wait();
                    storage
                        .stage_file("p", empty, File::open(path).unwrap(), token)
                        .unwrap()
                        .unwrap()
                })
            })
            .collect::<Vec<_>>();
        tasks
            .into_iter()
            .map(|t| t.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_ne!(revisions[0], revisions[1]);
    for (i, c) in revisions.iter().enumerate() {
        assert_eq!(*c, revisions[i % 2]);
        assert_eq!(c.base_revision, None);
        storage
            .verify_file("p", "new", &c.result_revision, &c.uri, &token)
            .unwrap();
    }
    let dir = fs::read_dir(&root).unwrap().next().unwrap().unwrap().path();
    assert_eq!(fs::read_dir(dir).unwrap().count(), 2);
}

#[test]
fn locations_are_bound_to_the_exact_namespace_and_only_derived_from_canonical_digests() {
    let root = tempfile::tempdir().unwrap();
    let storage = Shared::open(&root).unwrap();
    let source = tempfile::NamedTempFile::new().unwrap();
    let token = CancellationToken::new();
    let import = |p: &str, id: &str| pin(storage.import_file(p, id, &source, &token).unwrap());
    let a = import("a", "bc");
    let b = import("ab", "c");
    let c = import("../p", "../../etc");
    for item in [&a, &b, &c] {
        assert!(stored(item).starts_with(root.path().canonicalize().unwrap()));
        assert_eq!(item.base_revision, a.base_revision);
    }
    assert_ne!(a.uri, b.uri);
    assert_ne!(a.uri, c.uri);
    let rev = a.base_revision.as_deref().unwrap();
    let uri = a.uri.as_deref().unwrap();
    for (p, id, r, u) in [
        ("ab", "c", rev, uri),
        ("a", "bc", rev, "file:///tmp/elsewhere"),
        ("a", "bc", rev, b.uri.as_deref().unwrap()),
        ("a", "bc", "../../seed", uri),
        ("a", "bc", &rev.to_uppercase(), uri),
    ] {
        assert!(matches!(
            storage.verify_file(p, id, r, u, &token),
            Err(Error::InvalidRevision)
        ));
    }
}

#[test]
fn corrupt_objects_fail_verification_without_leaking_partial_copies_or_repairing_history() {
    let root = tempfile::tempdir().unwrap();
    let storage = Shared::open(&root).unwrap();
    let source = tempfile::NamedTempFile::new().unwrap();
    let token = CancellationToken::new();
    let base = pin(storage.import_file("p", "id", &source, &token).unwrap());
    let path = stored(&base);
    fs::remove_file(&path).unwrap();
    fs::write(&path, "changed").unwrap();
    let attempt = tempfile::tempdir().unwrap();
    assert!(matches!(
        storage.checkout_file("p", &base, &attempt.path().join("out"), false, &token),
        Err(Error::InvalidRevision)
    ));
    assert_eq!(fs::read_dir(&attempt).unwrap().count(), 0);
    assert!(matches!(
        storage.import_file("p", "id", &source, &token),
        Err(Error::InvalidRevision)
    ));
    assert_eq!(fs::read(path).unwrap(), b"changed");
}

#[test]
fn cancellation_and_non_regular_sources_leave_no_objects() {
    let root = tempfile::tempdir().unwrap();
    let storage = Shared::open(&root).unwrap();
    let source = tempfile::NamedTempFile::new().unwrap();
    let token = CancellationToken::new();
    assert!(matches!(
        storage.import_file("p", "id", &root, &token),
        Err(Error::InvalidFile)
    ));
    token.cancel();
    assert!(matches!(
        storage.import_file("p", "id", &source, &token),
        Err(Error::Cancelled)
    ));
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
}

#[cfg(unix)]
#[test]
fn refuse_symlinks_even_when_the_target_has_the_expected_digest() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let storage = Shared::open(&root).unwrap();
    let source = tempfile::NamedTempFile::new().unwrap();
    let token = CancellationToken::new();
    let base = pin(storage.import_file("p", "id", &source, &token).unwrap());
    let path = stored(&base);
    let dir = path.parent().unwrap();
    let verify = || {
        storage.verify_file(
            "p",
            "id",
            base.base_revision.as_ref().unwrap(),
            base.uri.as_ref().unwrap(),
            &token,
        )
    };
    fs::remove_file(&path).unwrap();
    symlink(source.path(), &path).unwrap();
    assert!(matches!(verify(), Err(Error::InvalidFile)));
    let other = root.path().join("old");
    fs::rename(dir, &other).unwrap();
    symlink(&other, dir).unwrap();
    assert!(matches!(verify(), Err(Error::InvalidRevision)));
    assert!(matches!(
        storage.import_file("p", "id", &source, &token),
        Err(Error::InvalidRevision)
    ));
}

#[test]
fn cloned_file_handles_cannot_split_the_input_between_concurrent_transfers() {
    use std::io::{Seek, SeekFrom};
    let root = tempfile::tempdir().unwrap();
    let storage = Shared::open(&root).unwrap();
    let source = tempfile::NamedTempFile::new().unwrap();
    let content: Vec<u8> = (0..500_000).map(|i| (i % 251) as u8).collect();
    fs::write(&source, &content).unwrap();
    let mut handle = File::open(&source).unwrap();
    handle.seek(SeekFrom::Start(42)).unwrap();
    let empty = PinnedArtifact {
        id: "new".into(),
        kind: ArtifactKind::File,
        base_revision: None,
        uri: None,
    };
    let token = CancellationToken::new();
    let barrier = std::sync::Barrier::new(4);
    let stage = || {
        let cloned = handle.try_clone().unwrap();
        barrier.wait();
        storage
            .stage_file("p", &empty, cloned, &token)
            .unwrap()
            .unwrap()
    };
    std::thread::scope(|scope| {
        let tasks = (0..4).map(|_| scope.spawn(stage)).collect::<Vec<_>>();
        for task in tasks {
            let result = task.join().unwrap();
            let file = url::Url::parse(&result.uri)
                .unwrap()
                .to_file_path()
                .unwrap();
            assert_eq!(fs::read(file).unwrap(), content);
        }
    });
    #[cfg(unix)]
    assert_eq!(handle.stream_position().unwrap(), 42);
}

#[test]
fn missing_bases_are_detected_even_when_an_unchanged_file_is_selected() {
    let root = tempfile::tempdir().unwrap();
    let storage = Shared::open(&root).unwrap();
    let source = tempfile::NamedTempFile::new().unwrap();
    let token = CancellationToken::new();
    let base = pin(storage.import_file("p", "id", &source, &token).unwrap());
    let path = stored(&base);
    fs::remove_file(&path).unwrap();
    assert!(matches!(
        storage.stage_file("p", &base, File::open(&source).unwrap(), &token),
        Err(Error::MissingRevision)
    ));
    assert!(!path.exists());
    fs::remove_dir(path.parent().unwrap()).unwrap();
    let verify = || {
        storage.verify_file(
            "p",
            "id",
            base.base_revision.as_ref().unwrap(),
            base.uri.as_ref().unwrap(),
            &token,
        )
    };
    assert!(matches!(verify(), Err(Error::MissingRevision)));
    token.cancel();
    assert!(matches!(verify(), Err(Error::Cancelled)));
    assert!(matches!(
        storage.stage_file("p", &base, File::open(&source).unwrap(), &token),
        Err(Error::Cancelled)
    ));
    assert!(matches!(
        storage.checkout_file("p", &base, &root.path().join("a"), false, &token),
        Err(Error::Cancelled)
    ));
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
}
