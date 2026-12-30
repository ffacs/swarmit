#[path = "common/git.rs"]
mod fixture;
use fixture::*;
use git2::ObjectFormat;
use std::fs;
use swarmit::{
    artifact::{Error, Shared},
    store::{Access::*, ArtifactChange, PinnedArtifact},
};
use tokio_util::sync::CancellationToken;

fn updated(base: &PinnedArtifact, change: &ArtifactChange) -> PinnedArtifact {
    PinnedArtifact {
        base_revision: Some(change.result_revision.clone()),
        ..base.clone()
    }
}

#[test]
fn partial_worktrees_preserve_hidden_files_and_record_both_sides_of_renames() {
    for format in [ObjectFormat::Sha1, ObjectFormat::Sha256] {
        let (_root, shared, pin) = backend(format);
        let attempt = tempfile::tempdir().unwrap();
        let token = CancellationToken::new();
        let scope = [grant(Read, &["api"]), grant(Write, &["api", "src"])];
        let worker = shared
            .checkout_git("library", &pin, &scope, attempt.path(), &token)
            .unwrap();
        let stage = || shared.stage_git("library", &pin, &scope, worker.path(), &token);
        assert!(stage().unwrap().is_none());
        fs::create_dir_all(worker.path().join("src/internal")).unwrap();
        fs::rename(
            worker.path().join("api/books.yaml"),
            worker.path().join("src/internal/contract"),
        )
        .unwrap();
        fs::write(worker.path().join("src/empty"), b"").unwrap();
        fs::write(worker.path().join("api/other"), vec![0xf1; 200_000]).unwrap();
        let change = stage().unwrap().unwrap();
        assert_eq!(
            change.paths,
            [
                "api/books.yaml",
                "api/other",
                "src/empty",
                "src/internal/contract"
            ]
        );
        assert_eq!(change.base_revision, pin.base_revision);
        assert_eq!(change.id, pin.id);
        assert_eq!(Some(&change.uri), pin.uri.as_ref());
        let repo = bare(&change.uri);
        let new = git2::Oid::from_str_ext(&change.result_revision, format).unwrap();
        let commit = repo.find_commit(new).unwrap();
        assert_eq!(commit.parent_count(), 1);
        assert_eq!(
            Some(commit.parent_id(0).unwrap().to_string()),
            pin.base_revision
        );
        assert!(repo.head().is_err());
        assert_eq!(repo.references().unwrap().count(), 2);
        shared
            .verify_git(
                "library",
                &pin.id,
                Some(&change.result_revision),
                &change.uri,
                &token,
            )
            .unwrap();
        let full = shared
            .checkout_git(
                "library",
                &updated(&pin, &change),
                &[grant(Read, &[])],
                attempt.path(),
                &token,
            )
            .unwrap();
        for (name, contents) in [
            ("src/empty", b"".as_slice()),
            ("src/internal/contract", b"query: title\n"),
            ("api-key", b"unrelated"),
            ("data.bin", &[0, 255, 1, 0]),
        ] {
            assert_eq!(fs::read(full.path().join(name)).unwrap(), contents);
        }
        assert!(!full.path().join("api/books.yaml").exists());
        assert_eq!(
            fs::read(full.path().join("api/other")).unwrap(),
            vec![0xf1; 200_000]
        );
        let old = shared
            .checkout_git("library", &pin, &scope, attempt.path(), &token)
            .unwrap();
        assert!(old.path().join("api/books.yaml").exists());
    }
}

#[test]
fn wrong_scope_overwrites_deletions_and_replacements_leave_no_new_refs() {
    let (_root, shared, pin) = backend(ObjectFormat::Sha1);
    let attempt = tempfile::tempdir().unwrap();
    let token = CancellationToken::new();
    let scope = [grant(Read, &["api"]), grant(Write, &["src"])];
    let worker = shared
        .checkout_git("library", &pin, &scope, attempt.path(), &token)
        .unwrap();
    let stage = || shared.stage_git("library", &pin, &scope, worker.path(), &token);
    let extra = worker.path().join("src2");
    fs::write(&extra, b"extra").unwrap();
    assert!(matches!(stage(), Err(Error::InvalidScope)));
    fs::remove_file(extra).unwrap();
    let readonly = worker.path().join("api/other");
    fs::remove_file(&readonly).unwrap();
    assert!(matches!(stage(), Err(Error::InvalidScope)));
    let unauthorized = b"tampered";
    fs::write(&readonly, unauthorized).unwrap();
    assert!(matches!(stage(), Err(Error::InvalidScope)));
    let repo = bare(pin.uri.as_ref().unwrap());
    let rejected = git2::Oid::hash_object(git2::ObjectType::Blob, unauthorized).unwrap();
    assert!(repo.find_blob(rejected).is_err());
    let blind = [grant(Write, &["api"])];
    let writer = shared
        .checkout_git("library", &pin, &blind, attempt.path(), &token)
        .unwrap();
    fs::write(writer.path().join("api"), b"remove hidden files").unwrap();
    assert!(matches!(
        shared.stage_git("library", &pin, &blind, writer.path(), &token),
        Err(Error::InvalidTree)
    ));
    assert_eq!(repo.references().unwrap().count(), 1);
}

#[test]
fn blind_writes_do_not_imply_removing_files_and_an_empty_repository_gets_a_root_commit() {
    let (root, shared, pin) = backend(ObjectFormat::Sha1);
    let attempt = tempfile::tempdir().unwrap();
    let token = CancellationToken::new();
    let scope = [grant(Write, &[])];
    let other = Shared::open(&root).unwrap();
    let empty = as_pin(other.import_git("new", "backend", None, &token).unwrap());
    for (project, base) in [("library", &pin), ("new", &empty)] {
        let writer = shared
            .checkout_git(project, base, &scope, attempt.path(), &token)
            .unwrap();
        let stage = || shared.stage_git(project, base, &scope, writer.path(), &token);
        assert!(stage().unwrap().is_none());
        fs::write(writer.path().join("data.bin"), b"changed").unwrap();
        let change = stage().unwrap().unwrap();
        assert_eq!(change.paths, ["data.bin"]);
        let repo = bare(&change.uri);
        let commit = repo
            .find_commit(git2::Oid::from_str(&change.result_revision).unwrap())
            .unwrap();
        assert_eq!(
            commit.parent_count(),
            usize::from(base.base_revision.is_some())
        );
        let next = shared
            .checkout_git(
                project,
                &updated(base, &change),
                &[grant(Read, &[])],
                attempt.path(),
                &token,
            )
            .unwrap();
        assert_eq!(fs::read(next.path().join("data.bin")).unwrap(), b"changed");
        assert_eq!(next.path().join("api/other").exists(), project == "library");
    }
}

#[cfg(unix)]
#[test]
fn executable_mode_only_changes_require_permission_and_survive_checkout() {
    use std::os::unix::fs::PermissionsExt;
    let (_root, shared, pin) = backend(ObjectFormat::Sha1);
    let attempt = tempfile::tempdir().unwrap();
    let token = CancellationToken::new();
    let scope = [grant(Read, &[]), grant(Write, &["api"])];
    let worker = shared
        .checkout_git("library", &pin, &scope, attempt.path(), &token)
        .unwrap();
    let start = worker.path().join("start");
    fs::set_permissions(&start, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(
        shared.stage_git("library", &pin, &scope, worker.path(), &token),
        Err(Error::InvalidScope)
    ));
    let full = [grant(Read, &[]), grant(Write, &[])];
    let change = shared
        .stage_git("library", &pin, &full, worker.path(), &token)
        .unwrap()
        .unwrap();
    assert_eq!(change.paths, ["start"]);
    let next = shared
        .checkout_git(
            "library",
            &updated(&pin, &change),
            &full,
            attempt.path(),
            &token,
        )
        .unwrap();
    assert_eq!(
        next.path()
            .join("start")
            .metadata()
            .unwrap()
            .permissions()
            .mode()
            & 0o111,
        0
    );
}

#[cfg(unix)]
#[test]
fn directory_symlinks_hard_links_and_git_metadata_are_not_worker_results() {
    use std::os::unix::fs::symlink;
    let (_root, shared, pin) = backend(ObjectFormat::Sha1);
    let attempt = tempfile::tempdir().unwrap();
    let token = CancellationToken::new();
    let scope = [grant(Write, &[])];
    let external = attempt.path().join("external");
    fs::create_dir(&external).unwrap();
    fs::write(external.join("file"), "outside").unwrap();
    let worker = shared
        .checkout_git("library", &pin, &scope, attempt.path(), &token)
        .unwrap();
    let stage = || shared.stage_git("library", &pin, &scope, worker.path(), &token);
    let path = worker.path().join("selected");
    symlink(&external, &path).unwrap();
    assert!(matches!(stage(), Err(Error::InvalidFile)));
    fs::remove_file(&path).unwrap();
    fs::hard_link(external.join("file"), &path).unwrap();
    assert!(matches!(stage(), Err(Error::InvalidFile)));
    fs::remove_file(&path).unwrap();
    let hidden = worker.path().join(".GIt");
    fs::create_dir(&hidden).unwrap();
    assert!(matches!(stage(), Err(Error::InvalidTree)));
    fs::remove_dir(hidden).unwrap();
    fs::remove_dir(worker.path()).unwrap();
    symlink(&external, worker.path()).unwrap();
    assert!(matches!(stage(), Err(Error::InvalidRevision)));
    drop(worker);
    assert_eq!(fs::read(external.join("file")).unwrap(), b"outside");
}

#[test]
fn simultaneous_staging_does_not_share_an_index_or_update_the_default_branch() {
    let (_root, shared, pin) = backend(ObjectFormat::Sha1);
    let attempt = tempfile::tempdir().unwrap();
    let token = CancellationToken::new();
    let scope = [grant(Read, &[]), grant(Write, &["api"])];
    let barrier = std::sync::Barrier::new(4);
    let stage = |i: u8| {
        barrier.wait();
        let worker = shared
            .checkout_git("library", &pin, &scope, attempt.path(), &token)
            .unwrap();
        fs::write(worker.path().join("api/other"), [i]).unwrap();
        let result = shared
            .stage_git("library", &pin, &scope, worker.path(), &token)
            .unwrap()
            .unwrap();
        let copy = shared
            .checkout_git(
                "library",
                &updated(&pin, &result),
                &scope,
                attempt.path(),
                &token,
            )
            .unwrap();
        assert_eq!(fs::read(copy.path().join("api/other")).unwrap(), [i]);
        assert_eq!(result.paths, ["api/other"]);
    };
    std::thread::scope(|threads| {
        for i in 0..4 {
            let stage = &stage;
            threads.spawn(move || stage(i));
        }
    });
    let repo = bare(pin.uri.as_ref().unwrap());
    assert!(repo.head().is_err());
    assert_eq!(repo.references().unwrap().count(), 5);
}

#[test]
fn an_existing_corrupt_blob_cannot_be_reused_in_a_retained_revision() {
    let (_root, shared, pin) = backend(ObjectFormat::Sha1);
    let attempt = tempfile::tempdir().unwrap();
    let token = CancellationToken::new();
    let scope = [grant(Write, &[])];
    let worker = shared
        .checkout_git("library", &pin, &scope, attempt.path(), &token)
        .unwrap();
    fs::write(worker.path().join("result"), b"wanted").unwrap();
    let uri = pin.uri.as_deref().unwrap();
    let repo = bare(uri);
    let object = |data: &[u8]| {
        let oid = repo.blob(data).unwrap().to_string();
        repo.path().join("objects").join(&oid[..2]).join(&oid[2..])
    };
    let target = object(b"wanted");
    let wrong = object(b"broken");
    drop(repo);
    fs::remove_file(&target).unwrap();
    fs::copy(&wrong, &target).unwrap();
    let staged = shared.stage_git("library", &pin, &scope, worker.path(), &token);
    assert!(staged.is_err(), "{staged:?}");
    assert_eq!(bare(uri).references().unwrap().count(), 1);
}

#[test]
fn even_authorized_blobs_stay_local_when_any_file_is_outside_scope() {
    let (_root, shared, pin) = backend(ObjectFormat::Sha1);
    let attempt = tempfile::tempdir().unwrap();
    let token = CancellationToken::new();
    let scope = [grant(Read, &[]), grant(Write, &["api"])];
    let worker = shared
        .checkout_git("library", &pin, &scope, attempt.path(), &token)
        .unwrap();
    let stage = || shared.stage_git("library", &pin, &scope, worker.path(), &token);
    let repo = bare(pin.uri.as_deref().unwrap());
    let objects = repo.path().join("objects");
    let before = fs::read_dir(&objects).unwrap().count();
    assert!(stage().unwrap().is_none());
    assert_eq!(fs::read_dir(&objects).unwrap().count(), before);
    let body = b"must stay local";
    fs::write(worker.path().join("api/other"), body).unwrap();
    fs::remove_file(worker.path().join("start")).unwrap();
    assert!(matches!(stage(), Err(Error::InvalidScope)));
    let id = git2::Oid::hash_object(git2::ObjectType::Blob, body).unwrap();
    assert!(!repo.odb().unwrap().exists(id));
    assert_eq!(repo.references().unwrap().count(), 1);
    token.cancel();
    assert!(matches!(stage(), Err(Error::Cancelled)));
}

#[test]
fn a_blind_case_variant_preserves_the_hidden_blob_and_never_merges_on_checkout() {
    let (_root, shared, pin) = backend(ObjectFormat::Sha1);
    let attempt = tempfile::tempdir().unwrap();
    let token = CancellationToken::new();
    let scope = [grant(Write, &["api"])];
    let work = shared
        .checkout_git("library", &pin, &scope, attempt.path(), &token)
        .unwrap();
    fs::create_dir(work.path().join("api")).unwrap();
    fs::write(work.path().join("api/Books.yaml"), b"new").unwrap();
    let aliases = work.path().join("api/books.yaml").exists();
    let change = shared
        .stage_git("library", &pin, &scope, work.path(), &token)
        .unwrap()
        .unwrap();
    assert_eq!(change.paths, ["api/Books.yaml"]);
    let repo = bare(&change.uri);
    let tree = repo
        .find_commit(git2::Oid::from_str(&change.result_revision).unwrap())
        .unwrap()
        .tree()
        .unwrap();
    for (name, bytes) in [
        ("api/Books.yaml", b"new".as_slice()),
        ("api/books.yaml", b"query: title\n".as_slice()),
    ] {
        let oid = tree.get_path(std::path::Path::new(name)).unwrap().id();
        assert_eq!(repo.find_blob(oid).unwrap().content(), bytes);
    }
    let full = shared.checkout_git(
        "library",
        &updated(&pin, &change),
        &[grant(Read, &[])],
        attempt.path(),
        &token,
    );
    if aliases {
        assert!(matches!(full, Err(Error::InvalidTree)));
        assert_eq!(fs::read_dir(attempt.path()).unwrap().count(), 1);
    } else {
        let full = full.unwrap();
        assert_eq!(
            fs::read(full.path().join("api/Books.yaml")).unwrap(),
            b"new"
        );
        assert_eq!(
            fs::read(full.path().join("api/books.yaml")).unwrap(),
            b"query: title\n"
        );
    }
}

#[test]
fn stage_ignore_skips_untracked_build_caches_without_hiding_tracked_files() {
    let (_root, shared, pin) = backend(ObjectFormat::Sha1);
    let attempt = tempfile::tempdir().unwrap();
    let token = CancellationToken::new();
    let scope = [grant(Read, &[]), grant(Write, &["api"])];
    let worker = shared
        .checkout_git("library", &pin, &scope, attempt.path(), &token)
        .unwrap();

    // Write authorized change + untracked build caches outside write scope.
    fs::write(worker.path().join("api/books.yaml"), b"query: author\n").unwrap();
    fs::create_dir_all(worker.path().join("__pycache__")).unwrap();
    fs::write(worker.path().join("__pycache__/mod.pyc"), b"bytecode").unwrap();
    fs::create_dir_all(worker.path().join("build/tmp")).unwrap();
    fs::write(worker.path().join("build/tmp/cache.bin"), b"junk").unwrap();

    // Without stage_ignore, untracked caches outside scope fail with InvalidScope.
    assert!(matches!(
        shared.stage_git("library", &pin, &scope, worker.path(), &token),
        Err(Error::InvalidScope)
    ));

    // With stage_ignore, untracked build caches are skipped and only authorized changes stage.
    let ignore = vec!["__pycache__".into(), "build/tmp".into()];
    let change = shared
        .stage_git_with_options(
            "library",
            &pin,
            &scope,
            worker.path(),
            false,
            &ignore,
            &token,
        )
        .unwrap()
        .unwrap();
    assert_eq!(change.paths, vec!["api/books.yaml"]);

    // Ignored patterns can never hide edits/deletions of tracked files (e.g. `api-key`).
    let ignore_tracked = vec!["api-key".into()];
    fs::remove_file(worker.path().join("api-key")).unwrap();
    assert!(matches!(
        shared.stage_git_with_options(
            "library",
            &pin,
            &scope,
            worker.path(),
            false,
            &ignore_tracked,
            &token,
        ),
        Err(Error::InvalidScope)
    ));
}
