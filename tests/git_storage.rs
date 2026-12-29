#[path = "common/git.rs"]
mod fixture;
use fixture::*;
use git2::ObjectFormat;
use swarmit::{
    artifact::{Error, Shared},
    store::ArtifactKind,
};
use tokio_util::sync::CancellationToken;

#[test]
fn import_keeps_exact_history_without_later_commits_worktree_data_or_a_default_branch() {
    for format in [ObjectFormat::Sha1, ObjectFormat::Sha256] {
        let root = tempfile::tempdir().unwrap();
        let work = tempfile::tempdir().unwrap();
        let source = work.path().to_owned();
        let repo = init(&source, format);
        let first = one_file(&repo, "schema", b"v1", 0o100644);
        let chosen = one_file(&repo, "schema", b"v2", 0o100755);
        let later = one_file(&repo, "schema", b"v3", 0o100644);
        std::fs::write(source.join("schema"), b"dirty").unwrap();
        let shared = Shared::open(&root).unwrap();
        let token = CancellationToken::new();
        let revision = chosen.to_string();
        let seed = shared
            .import_git("p", "api", Some((&source, &revision)), &token)
            .unwrap();
        assert_eq!(seed.kind, ArtifactKind::Git);
        assert_eq!(seed.revision.as_ref(), Some(&revision));
        assert_eq!(repo.head().unwrap().target(), Some(later));
        assert_eq!(std::fs::read(source.join("schema")).unwrap(), b"dirty");
        drop(repo);
        drop(work);
        let restored = Shared::open(&root).unwrap();
        let reopened = restored
            .import_git("p", "api", Some((&source, &revision)), &token)
            .unwrap();
        assert_eq!(seed, reopened);
        let location = seed.uri.unwrap();
        let dst = bare(&location);
        assert_eq!(dst.object_format(), format);
        assert!(dst.is_bare());
        assert!(dst.head().is_err());
        assert!(dst.remotes().unwrap().is_empty());
        assert_eq!(dst.references().unwrap().count(), 1);
        assert!(dst.find_commit(later).is_err());
        let pinned = dst.find_commit(chosen).unwrap();
        assert_eq!(pinned.parent(0).unwrap().id(), first);
        let entry = pinned
            .tree()
            .unwrap()
            .get_name("schema")
            .unwrap()
            .to_owned();
        assert_eq!(entry.filemode(), 0o100755);
        assert_eq!(dst.find_blob(entry.id()).unwrap().content(), b"v2");
        assert!(matches!(
            restored.verify_git("p", "api", Some(&first.to_string()), &location, &token),
            Err(Error::MissingRevision)
        ));
        for (project, id) in [("other", "api"), ("p", "frontend")] {
            assert!(matches!(
                restored.verify_git(project, id, Some(&revision), &location, &token),
                Err(Error::InvalidRevision)
            ));
        }
    }
}

#[test]
fn reject_mutable_names_short_ids_and_symlink_trees_before_installing_any_repository() {
    let root = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let src = init(work.path(), ObjectFormat::Sha1);
    let id = one_file(&src, "a", b"body", 0o100644).to_string();
    let symlink = one_file(&src, "link", b"../../unrelated", 0o120000).to_string();
    let shared = Shared::open(&root).unwrap();
    let token = CancellationToken::new();
    let import =
        |revision: &str| shared.import_git("p", "r", Some((work.path(), revision)), &token);
    for bad in ["HEAD", "refs/heads/main", &id[..12], &"0".repeat(40), ""] {
        assert!(matches!(import(bad), Err(Error::InvalidRevision)));
    }
    assert!(matches!(import(&symlink), Err(Error::InvalidTree)));
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
    let seed = import(&id).unwrap();
    let repo = bare(seed.uri.as_ref().unwrap());
    repo.find_reference(&format!("refs/swarmit/revisions/{id}"))
        .unwrap()
        .delete()
        .unwrap();
    assert!(matches!(import(&id), Err(Error::MissingRevision)));
}

#[test]
fn no_seed_means_an_empty_bare_repository_and_cancellation_leaves_no_directory() {
    let root = tempfile::tempdir().unwrap();
    let storage = Shared::open(&root).unwrap();
    let token = CancellationToken::new();
    let seed = storage.import_git("p", "new", None, &token).unwrap();
    assert!(seed.revision.is_none());
    let repo = bare(seed.uri.as_ref().unwrap());
    assert!(repo.is_bare());
    assert_eq!(repo.references().unwrap().count(), 0);
    assert_eq!(
        repo.config().unwrap().get_string("core.fsync").unwrap(),
        "committed"
    );
    token.cancel();
    assert!(matches!(
        storage.import_git("p", "other", None, &token),
        Err(Error::Cancelled)
    ));
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
}

#[test]
fn locally_rewritten_parents_cannot_truncate_the_imported_history() {
    let root = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let src = init(work.path(), ObjectFormat::Sha1);
    one_file(&src, "a", b"parent", 0o100644);
    let child = one_file(&src, "a", b"child", 0o100644).to_string();
    let info = src.commondir().join("info");
    std::fs::create_dir_all(&info).unwrap();
    std::fs::write(info.join("grafts"), format!("{child}\n")).unwrap();
    drop(src);
    let shared = Shared::open(&root).unwrap();
    let token = CancellationToken::new();
    assert!(matches!(
        shared.import_git("p", "repo", Some((work.path(), &child)), &token),
        Err(Error::InvalidRevision)
    ));
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
}

#[test]
fn simultaneous_imports_expose_only_the_whole_repository() {
    let root = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let src = init(work.path(), ObjectFormat::Sha1);
    let id = one_file(&src, "a", b"body", 0o100644).to_string();
    let shared = Shared::open(&root).unwrap();
    let token = CancellationToken::new();
    let barrier = std::sync::Barrier::new(4);
    let import = || {
        barrier.wait();
        shared
            .import_git("p", "r", Some((work.path(), &id)), &token)
            .unwrap()
    };
    std::thread::scope(|scope| {
        let jobs = (0..4).map(|_| scope.spawn(import)).collect::<Vec<_>>();
        for job in jobs {
            assert_eq!(job.join().unwrap().revision.as_ref(), Some(&id));
        }
    });
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
}

#[test]
fn empty_seed_and_nonempty_seed_are_distinct_even_after_the_first_write() {
    let root = tempfile::tempdir().unwrap();
    let srcdir = tempfile::tempdir().unwrap();
    let source = init(srcdir.path(), ObjectFormat::Sha1);
    let chosen = one_file(&source, "a", b"seed", 0o100644).to_string();
    let token = CancellationToken::new();
    let storage = Shared::open(&root).unwrap();
    let input = Some((srcdir.path(), chosen.as_str()));
    storage.import_git("p", "a", input, &token).unwrap();
    assert!(matches!(
        storage.import_git("p", "a", None, &token),
        Err(Error::InvalidRevision)
    ));
    let empty = storage.import_git("p", "b", None, &token).unwrap();
    let repo = bare(empty.uri.as_ref().unwrap());
    let id = one_file(&repo, "a", b"seed", 0o100644);
    repo.reference(&format!("refs/swarmit/revisions/{id}"), id, false, "staged")
        .unwrap();
    assert_eq!(storage.import_git("p", "b", None, &token).unwrap(), empty);
    assert!(matches!(
        storage.import_git("p", "b", input, &token),
        Err(Error::InvalidRevision)
    ));
}

#[test]
fn missing_parent_is_detected_when_the_tip_and_its_files_are_still_present() {
    let root = tempfile::tempdir().unwrap();
    let storage = Shared::open(&root).unwrap();
    let token = CancellationToken::new();
    let empty = storage.import_git("p", "a", None, &token).unwrap();
    let uri = empty.uri.as_ref().unwrap();
    let repo = bare(uri);
    let parent = one_file(&repo, "a", b"before", 0o100644).to_string();
    let tip = one_file(&repo, "a", b"after", 0o100644);
    repo.reference(
        &format!("refs/swarmit/revisions/{tip}"),
        tip,
        false,
        "staged",
    )
    .unwrap();
    let check = || storage.verify_git("p", "a", Some(&tip.to_string()), uri, &token);
    check().unwrap();
    let p = repo
        .path()
        .join("objects")
        .join(&parent[..2])
        .join(&parent[2..]);
    drop(repo);
    std::fs::remove_file(p).unwrap();
    assert!(matches!(check(), Err(Error::MissingRevision)));
}

#[test]
fn file_directory_collisions_in_a_raw_tree_are_rejected_before_installation() {
    let root = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let src = init(work.path(), ObjectFormat::Sha1);
    let blob = src.blob(b"data").unwrap();
    let mut sub = src.treebuilder(None).unwrap();
    sub.insert("inside", blob, 0o100644).unwrap();
    let dir = sub.write().unwrap();
    let raw = [
        b"100644 foo\0".as_slice(),
        blob.as_bytes(),
        b"40000 foo\0",
        dir.as_bytes(),
    ]
    .concat();
    let tree = src
        .odb()
        .unwrap()
        .write(git2::ObjectType::Tree, &raw)
        .unwrap();
    // Write the record directly. The high-level tree reader already
    // rejects duplicates when libgit2 strict input checking is enabled.
    let record = format!(
        "tree {tree}\nauthor Fixture <fixture@example.test> 100 +0000\ncommitter Fixture <fixture@example.test> 100 +0000\n\ncollision\n"
    );
    let tip = src
        .odb()
        .unwrap()
        .write(git2::ObjectType::Commit, record.as_bytes())
        .unwrap();
    let storage = Shared::open(&root).unwrap();
    let token = CancellationToken::new();
    let result = storage.import_git("p", "a", Some((work.path(), &tip.to_string())), &token);
    assert!(matches!(result, Err(Error::InvalidTree)), "{result:?}");
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
}
