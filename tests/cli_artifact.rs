#[path = "common/cli.rs"]
mod cli;
#[path = "common/git.rs"]
mod git;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/service.rs"]
mod support;

use cli::*;
use git2::ObjectFormat;
use std::{collections::BTreeMap, fs};
use swarmit::{
    artifact::Shared,
    store::{Artifact, ArtifactKind, LeasePolicy, Store},
};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn file_descriptors_pin_bytes_and_are_ready_for_the_master() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mount = root.join("shared volume");
    fs::create_dir(&mount).unwrap();
    let source = root.join("survey.csv");
    fs::write(&source, b"raw\x00data").unwrap();
    let import = || {
        let mut cmd = app(root);
        cmd.args([
            "artifact",
            "import-file",
            "responses",
            "--project",
            "survey",
            "--source",
            "survey.csv",
            "--shared",
            "shared volume",
        ]);
        cmd
    };
    let first = success(&mut import()).await;
    let input: Artifact = serde_json::from_str(&first).unwrap();
    assert_eq!(input.kind, ArtifactKind::File);
    assert_eq!(input.id, "responses");
    assert_eq!(success(&mut import()).await, first);
    fs::write(source, b"edited").unwrap();
    let changed = success(&mut import()).await;
    assert_ne!(first, changed);
    let shared = Shared::open(&mount).unwrap();
    let cancel = CancellationToken::new();
    let database = root.join("master.db");
    let open = |project: &str, artifact: Artifact| {
        Store::open_shared(
            &database,
            LeasePolicy::default(),
            &BTreeMap::from([(project.to_owned(), vec![artifact])]),
            shared.clone(),
            &cancel,
        )
    };
    drop(open("survey", input.clone()).unwrap());
    assert!(open("other", input.clone()).is_err());
    assert!(open("survey", serde_json::from_str(&changed).unwrap()).is_err());
    drop(open("survey", input.clone()).unwrap());
    let restored = root.join("copy");
    shared
        .checkout_file("survey", &git::as_pin(input), &restored, false, &cancel)
        .unwrap();
    assert_eq!(fs::read(restored).unwrap(), b"raw\x00data");
}

#[tokio::test]
async fn git_descriptors_retain_just_the_requested_history_and_survive_loss_of_the_source() {
    for format in [ObjectFormat::Sha1, ObjectFormat::Sha256] {
        let root = tempfile::tempdir().unwrap();
        let mount = root.path().join("shared");
        fs::create_dir(&mount).unwrap();
        let work = tempfile::tempdir().unwrap();
        let source = work.path().to_path_buf();
        let repo = git::init(&source, format);
        let selected = git::one_file(&repo, "api", b"v1", 0o100644);
        let later = git::one_file(&repo, "api", b"v2", 0o100644);
        fs::write(source.join("api"), "local edits").unwrap();
        let import = |commit: &str| {
            let mut cmd = app(root.path());
            cmd.args([
                "artifact",
                "import-git",
                "backend",
                "--project",
                "library",
                "--shared",
                "shared",
                "--source",
            ])
            .arg(&source)
            .args(["--commit", commit]);
            cmd
        };
        failure(&mut import("main"), "invalid artifact revision").await;
        failure(
            &mut import(&selected.to_string()[..12]),
            "invalid artifact revision",
        )
        .await;
        let result = success(&mut import(&selected.to_string())).await;
        let seed: Artifact = serde_json::from_str(&result).unwrap();
        assert_eq!(seed.kind, ArtifactKind::Git);
        assert_eq!(seed.revision.as_ref().unwrap(), &selected.to_string());
        let retained = git::bare(seed.uri.as_deref().unwrap());
        assert!(retained.find_commit(selected).is_ok());
        assert!(retained.find_commit(later).is_err());
        assert_eq!(fs::read(source.join("api")).unwrap(), b"local edits");
        drop(repo);
        work.close().unwrap();
        assert_eq!(result, success(&mut import(&selected.to_string())).await);
        failure(&mut import(&later.to_string()), "invalid artifact revision").await;
        let config = BTreeMap::from([("library".into(), vec![seed])]);
        Store::open_shared(
            ":memory:",
            LeasePolicy::default(),
            &config,
            Shared::open(&mount).unwrap(),
            &CancellationToken::new(),
        )
        .unwrap();
    }
}

#[tokio::test]
async fn an_empty_git_store_requires_explicit_intent() {
    let dir = tempfile::tempdir().unwrap();
    let base = || {
        let mut cmd = app(dir.path());
        cmd.args([
            "artifact",
            "import-git",
            "backend",
            "--project",
            "library",
            "--shared",
            ".",
        ]);
        cmd
    };
    failure(&mut base(), "--source").await;
    failure(base().args(["--source", "."]), "--commit").await;
    failure(base().args(["--commit", "abc"]), "--source").await;
    failure(base().args(["--source", ".", "--empty"]), "--empty").await;
    failure(base().args(["--commit", "abc", "--empty"]), "--empty").await;
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    let result = success(base().arg("--empty")).await;
    let empty: Artifact = serde_json::from_str(&result).unwrap();
    assert_eq!(empty.revision, None);
    assert_eq!(empty.kind, ArtifactKind::Git);
    assert_eq!(empty.id, "backend");
    // libgit2's is_empty also compares HEAD with the user's default
    // branch. Check the actual contents independently of that setting.
    let repo = git::bare(empty.uri.as_deref().unwrap());
    assert_eq!(repo.references().unwrap().count(), 0);
    let mut objects = 0;
    repo.odb()
        .unwrap()
        .foreach(|_| {
            objects += 1;
            true
        })
        .unwrap();
    assert_eq!(objects, 0);
    Store::open_shared(
        ":memory:",
        LeasePolicy::default(),
        &BTreeMap::from([("library".into(), vec![empty])]),
        Shared::open(dir.path()).unwrap(),
        &CancellationToken::new(),
    )
    .unwrap();
    assert_eq!(result, success(base().arg("--empty")).await);
}

#[tokio::test]
async fn invalid_paths_and_blank_ids_leave_shared_storage_untouched() {
    let dir = tempfile::tempdir().unwrap();
    for (id, project, shared, message) in [
        (" ", "survey", ".", "blank"),
        ("a", " ", ".", "blank"),
        ("a", "survey", "missing", "shared storage"),
    ] {
        failure(
            app(dir.path()).args([
                "artifact",
                "import-git",
                id,
                "--project",
                project,
                "--shared",
                shared,
                "--empty",
            ]),
            message,
        )
        .await;
    }
    failure(
        app(dir.path()).args([
            "artifact",
            "import-git",
            "repo",
            "--project",
            "survey",
            "--shared",
            ".",
            "--source",
            "",
            "--commit",
            "main",
        ]),
        "--source",
    )
    .await;
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn blocked_descriptor_output_can_be_interrupted_after_the_import_commits() {
    use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
    use std::io::{self, Write};
    use tokio::time::{Duration, sleep, timeout};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::create_dir(root.join("mount")).unwrap();
    fs::write(root.join("input"), "survey").unwrap();
    let (reader, mut writer) = io::pipe().unwrap();
    let flags = fcntl_getfl(&writer).unwrap();
    fcntl_setfl(&writer, flags | OFlags::NONBLOCK).unwrap();
    loop {
        match writer.write_all(&[b'x'; 4096]) {
            Ok(()) => (),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(e) => panic!("cannot fill stdout pipe: {e}"),
        }
    }
    fcntl_setfl(&writer, flags).unwrap();
    let mut child = app(root)
        .args([
            "artifact",
            "import-file",
            "input",
            "--project",
            "survey",
            "--shared",
            "mount",
            "--source",
            "input",
        ])
        .stdout(writer)
        .spawn()
        .unwrap();
    timeout(Duration::from_secs(8), async {
        loop {
            if let Some(d) = fs::read_dir(root.join("mount")).unwrap().next() {
                let files = fs::read_dir(d.unwrap().path()).unwrap();
                if files.flatten().any(|f| f.file_name().len() == 64) {
                    break;
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    sleep(Duration::from_millis(100)).await;
    let pid = child.id().unwrap() as i32;
    assert!(pid > 0 && child.try_wait().unwrap().is_none());
    // SAFETY: signal only the importing child while its reader remains idle.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
    let status = timeout(Duration::from_secs(5), child.wait())
        .await
        .unwrap()
        .unwrap();
    // A default signal death would have no exit code.
    assert_eq!(status.code(), Some(1));
    drop(reader);
}

#[tokio::test]
async fn artifact_list_exposes_ids_kinds_and_revisions_without_uris() {
    let dir = tempfile::tempdir().unwrap();
    let seeds = BTreeMap::from([(
        "survey".to_owned(),
        vec![
            Artifact {
                id: "repo".into(),
                kind: ArtifactKind::Git,
                revision: Some("rev-git-1".into()),
                uri: Some("/secret/shared/repo.git".into()),
            },
            Artifact {
                id: "report".into(),
                kind: ArtifactKind::File,
                revision: None,
                uri: None,
            },
            Artifact {
                id: "dataset".into(),
                kind: ArtifactKind::File,
                revision: Some("sha-file-1".into()),
                uri: Some("/secret/shared/dataset.bin".into()),
            },
        ],
    )]);
    let (master, _, _writer, thread) =
        support::setup(move || Store::open_configured(":memory:", LeasePolicy::default(), &seeds))
            .await;
    let live = grpc::Running::start(master).await;

    let mut list_member = client(dir.path(), &live.endpoint, "member");
    list_member.args(["artifact", "list"]);
    let body = json(&mut list_member).await;
    assert_eq!(body["project_id"], "survey");
    let items = body["artifacts"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(items[0]["id"], "dataset");
    assert_eq!(items[0]["kind"], "file");
    assert_eq!(items[0]["revision"], "sha-file-1");
    assert!(items[0].get("uri").is_none());
    assert_eq!(items[1]["id"], "repo");
    assert_eq!(items[1]["kind"], "git");
    assert_eq!(items[1]["revision"], "rev-git-1");
    assert!(items[1].get("uri").is_none());
    assert_eq!(items[2]["id"], "report");
    assert_eq!(items[2]["kind"], "file");
    assert!(items[2]["revision"].is_null());

    let text_out =
        success(client(dir.path(), &live.endpoint, "owner").args(["artifact", "list"])).await;
    assert!(text_out.contains("dataset  file  sha-file-1"));
    assert!(text_out.contains("repo  git  rev-git-1"));
    assert!(text_out.contains("report  file  unpublished"));
    assert!(!text_out.contains("/secret/shared/"));

    failure(
        client(dir.path(), &live.endpoint, "worker").args(["artifact", "list"]),
        "PermissionDenied",
    )
    .await;

    live.close().await;
    thread.shutdown().await.unwrap();
}
