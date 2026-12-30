#[path = "common/git.rs"]
mod fixture;
use std::fs;

use fixture::*;
use git2::ObjectFormat;
use swarmit::{
    artifact::{Error, Shared},
    store::{Access::*, ArtifactKind, Grant},
};
use tokio_util::sync::CancellationToken;

#[test]
fn worktrees_export_only_read_grants_and_keep_other_attempts_and_the_original_unchanged() {
    let (_root, shared, pin) = backend(ObjectFormat::Sha1);
    let token = CancellationToken::new();
    let attempt = tempfile::tempdir().unwrap();
    let scope = [
        grant(Read, &["api"]),
        grant(Read, &["start"]),
        grant(Write, &["api/books.yaml", "data.bin"]),
        Grant {
            id: "frontend".into(),
            access: Read,
            paths: vec![],
        },
    ];
    let checkout = || {
        shared
            .checkout_git("library", &pin, &scope, attempt.path(), &token)
            .unwrap()
    };
    let a = checkout();
    let b = checkout();
    assert_ne!(a.path(), b.path());
    for missing in ["data.bin", "api-key", ".git"] {
        assert!(!a.path().join(missing).exists());
    }
    assert_eq!(fs::read_dir(a.path()).unwrap().count(), 2);
    let editable = a.path().join("api/books.yaml");
    let executable = a.path().join("start").metadata().unwrap().permissions();
    assert!(!editable.metadata().unwrap().permissions().readonly());
    assert!(
        a.path()
            .join("api/other")
            .metadata()
            .unwrap()
            .permissions()
            .readonly()
    );
    assert!(executable.readonly());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(executable.mode() & 0o777, 0o500);
    }
    fs::write(&editable, b"unpublished").unwrap();
    drop(a);
    assert_eq!(
        fs::read(b.path().join("api/books.yaml")).unwrap(),
        b"query: title\n"
    );
    let c = checkout();
    assert_eq!(
        fs::read(c.path().join("api/books.yaml")).unwrap(),
        b"query: title\n"
    );
    drop((b, c));
    assert_eq!(fs::read_dir(attempt.path()).unwrap().count(), 0);
}

#[test]
fn exact_file_read_whole_repo_and_blind_writes_are_distinct() {
    let (_root, shared, pin) = backend(ObjectFormat::Sha256);
    let token = CancellationToken::new();
    let attempt = tempfile::tempdir().unwrap();
    let checkout = |scope: &[Grant]| {
        shared
            .checkout_git("library", &pin, scope, attempt.path(), &token)
            .unwrap()
    };
    let limited = checkout(&[grant(Read, &["api/books.yaml"])]);
    assert_eq!(fs::read_dir(limited.path().join("api")).unwrap().count(), 1);
    assert!(!limited.path().join("api/other").exists());
    assert!(
        limited
            .path()
            .join("api/books.yaml")
            .metadata()
            .unwrap()
            .permissions()
            .readonly()
    );
    let blind = checkout(&[grant(Write, &[])]);
    assert_eq!(fs::read_dir(blind.path()).unwrap().count(), 0);
    let full = checkout(&[grant(Read, &[]), grant(Write, &[])]);
    assert_eq!(
        fs::read(full.path().join("data.bin")).unwrap(),
        [0, 255, 1, 0]
    );
    assert_eq!(fs::read_dir(full.path()).unwrap().count(), 4);
    assert!(!full.path().join(".git").exists());
    assert!(
        !full
            .path()
            .join("start")
            .metadata()
            .unwrap()
            .permissions()
            .readonly()
    );
}

#[test]
fn bad_scopes_wrong_projects_invalid_pins_and_cancellation_never_create_a_checkout() {
    let (_root, shared, pin) = backend(ObjectFormat::Sha1);
    let token = CancellationToken::new();
    let attempt = tempfile::tempdir().unwrap();
    let full = [grant(Read, &[])];
    let checkout = |project: &str, task: &_, scope: &[Grant]| {
        shared.checkout_git(project, task, scope, attempt.path(), &token)
    };
    for scope in [
        vec![],
        vec![grant(Read, &["../other"])],
        vec![grant(Read, &[".git"])],
        vec![grant(Write, &["api/.GiT/config"])],
        vec![grant(Write, &["a//b"])],
        vec![Grant {
            id: "elsewhere".into(),
            access: Read,
            paths: vec![],
        }],
    ] {
        assert!(matches!(
            checkout("library", &pin, &scope),
            Err(Error::InvalidScope)
        ));
    }
    assert!(matches!(
        checkout("survey", &pin, &full),
        Err(Error::InvalidRevision)
    ));
    let mut bad = pin.clone();
    bad.kind = ArtifactKind::File;
    assert!(matches!(
        checkout("library", &bad, &full),
        Err(Error::InvalidRevision)
    ));
    let mut bad = pin.clone();
    bad.base_revision = None;
    assert!(matches!(
        checkout("library", &bad, &full),
        Err(Error::InvalidRevision)
    ));
    bad.base_revision = Some("1".repeat(40));
    assert!(matches!(
        checkout("library", &bad, &full),
        Err(Error::MissingRevision)
    ));
    token.cancel();
    assert!(matches!(
        checkout("library", &pin, &full),
        Err(Error::Cancelled)
    ));
    assert_eq!(fs::read_dir(attempt.path()).unwrap().count(), 0);
}

#[test]
fn a_new_repository_has_a_workspace_before_its_first_publication() {
    let root = tempfile::tempdir().unwrap();
    let shared = Shared::open(&root).unwrap();
    let token = CancellationToken::new();
    let pin = as_pin(
        shared
            .import_git("library", "backend", None, &token)
            .unwrap(),
    );
    let attempt = tempfile::tempdir().unwrap();
    let dir = shared
        .checkout_git(
            "library",
            &pin,
            &[grant(Write, &["src"])],
            attempt.path(),
            &token,
        )
        .unwrap();
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    fs::create_dir(dir.path().join("src")).unwrap();
}

#[test]
fn names_that_alias_on_the_workspace_filesystem_do_not_silently_merge() {
    let root = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let src = init(work.path(), ObjectFormat::Sha1);
    let mut sub = src.treebuilder(None).unwrap();
    sub.insert("child", src.blob(b"x").unwrap(), 0o100644)
        .unwrap();
    let mut tree = src.treebuilder(None).unwrap();
    for dir in ["Data", "data"] {
        tree.insert(dir, sub.write().unwrap(), 0o040000).unwrap();
    }
    let revision = commit(&src, tree.write().unwrap()).to_string();
    let token = CancellationToken::new();
    let shared = Shared::open(&root).unwrap();
    let pin = as_pin(
        shared
            .import_git("library", "backend", Some((work.path(), &revision)), &token)
            .unwrap(),
    );
    let attempt = tempfile::tempdir().unwrap();
    fs::create_dir(attempt.path().join("dir")).unwrap();
    let aliases = attempt.path().join("DIR").exists();
    let result = shared.checkout_git("library", &pin, &[grant(Read, &[])], attempt.path(), &token);
    if aliases {
        assert!(matches!(result, Err(Error::InvalidTree)));
        assert_eq!(fs::read_dir(attempt.path()).unwrap().count(), 1);
    } else {
        assert_eq!(fs::read_dir(result.unwrap().path()).unwrap().count(), 2);
    }
}

#[test]
fn checkout_with_git_metadata_creates_scoped_single_commit_repo_and_stages_cleanly() {
    let (_root, shared, pin) = backend(ObjectFormat::Sha1);
    let token = CancellationToken::new();
    let attempt = tempfile::tempdir().unwrap();
    let scope = [grant(Read, &["api"]), grant(Write, &["api"])];
    let dir = shared
        .checkout_git_with_metadata("library", &pin, &scope, attempt.path(), true, &token)
        .unwrap();

    // Top-level .git exists and contains only one synthetic root commit with ONLY readable files.
    assert!(dir.path().join(".git").is_dir());
    let local = git2::Repository::open(dir.path()).unwrap();
    let head = local.head().unwrap().peel_to_commit().unwrap();
    assert_eq!(head.parent_count(), 0);
    let tree = head.tree().unwrap();
    assert!(
        tree.get_path(std::path::Path::new("api/books.yaml"))
            .is_ok()
    );
    assert!(tree.get_path(std::path::Path::new("api-key")).is_err());
    assert!(tree.get_path(std::path::Path::new("data.bin")).is_err());

    // Working tree starts clean; after editing an authorized file, diff shows the edit.
    let before_diff = local.diff_index_to_workdir(None, None).unwrap();
    assert_eq!(before_diff.deltas().len(), 0);
    fs::write(dir.path().join("api/books.yaml"), b"query: author\n").unwrap();
    let after_diff = local.diff_index_to_workdir(None, None).unwrap();
    assert_eq!(after_diff.deltas().len(), 1);

    // Staging with ignore_top_level_git=true publishes the edit cleanly and preserves hidden files.
    let change = shared
        .stage_git_with_metadata("library", &pin, &scope, dir.path(), true, &token)
        .unwrap()
        .unwrap();
    assert_eq!(change.paths, vec!["api/books.yaml"]);

    // Verify remote read_git_file and diff_git_revisions on the published revision!
    let preview = shared
        .read_git_file(
            "library",
            "backend",
            &change.result_revision,
            &change.uri,
            "api/books.yaml",
            4096,
            &token,
        )
        .unwrap();
    assert_eq!(preview.encoding, "utf-8");
    assert!(!preview.truncated);
    assert_eq!(preview.content.as_deref(), Some("query: author\n"));

    // Hidden files untouched in the new revision.
    let hidden = shared
        .read_git_file(
            "library",
            "backend",
            &change.result_revision,
            &change.uri,
            "api-key",
            4096,
            &token,
        )
        .unwrap();
    assert_eq!(hidden.content.as_deref(), Some("unrelated"));

    // Binary file classified as binary without content.
    let bin = shared
        .read_git_file(
            "library",
            "backend",
            &change.result_revision,
            &change.uri,
            "data.bin",
            4096,
            &token,
        )
        .unwrap();
    assert_eq!(bin.encoding, "binary");
    assert_eq!(bin.content, None);

    // Unified diff between base and new revision shows only api/books.yaml.
    let diff = shared
        .diff_git_revisions(
            "library",
            "backend",
            &change.uri,
            pin.base_revision.as_deref(),
            &change.result_revision,
            &[],
            65_536,
            &token,
        )
        .unwrap();
    assert_eq!(diff.changed_paths, vec!["api/books.yaml"]);
    assert!(!diff.truncated);
    assert!(diff.diff.contains("-query: title"));
    assert!(diff.diff.contains("+query: author"));

    // Nested .git directory is STILL rejected even when ignore_top_level_git=true.
    fs::create_dir(dir.path().join("api/.git")).unwrap();
    assert!(matches!(
        shared.stage_git_with_metadata("library", &pin, &scope, dir.path(), true, &token),
        Err(Error::InvalidTree)
    ));
}
