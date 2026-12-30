#[path = "common/cli.rs"]
mod cli;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/service.rs"]
mod support;
use std::fs;
use swarmit::{ssh, store::Store};

#[tokio::test]
async fn first_login_generates_once_and_only_the_public_half_is_enrolled() {
    let (master, auth, _, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let login = || {
        let mut cmd = cli::app(home);
        cmd.args([
            "login",
            "--project",
            "survey",
            "--master",
            &live.endpoint,
            "--host-key",
            support::credential("host").sha256(),
        ]);
        cmd
    };
    let err = cli::failure(&mut login(), "authorized_keys").await;
    let private = home.join(".swarmit/id_ed25519");
    let public = private.with_extension("pub");
    let original = fs::read(&private).unwrap();
    let line = fs::read_to_string(&public).unwrap();
    assert!(err.contains(line.trim()));
    assert!(!err.contains("PRIVATE KEY"));
    assert!(!home.join(".swarmit/config.json").exists());
    assert_eq!(
        ssh::read_key(&private)
            .unwrap()
            .public_key()
            .to_openssh()
            .unwrap(),
        line.trim()
    );
    auth.replace_keys(line.as_bytes()).unwrap();
    cli::success(&mut login()).await;
    assert_eq!(fs::read(&private).unwrap(), original);
    assert_eq!(
        cli::json(cli::app(home).arg("status")).await["project_id"],
        "survey"
    );
    fs::remove_file(&private).unwrap();
    cli::failure(&mut login(), "cannot read SSH private key").await;
    assert!(!private.exists());
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn malformed_keys_never_leak_or_get_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let file = support::identity(dir.path(), "bad");
    fs::write(&file, "private-malformed").unwrap();
    let err = cli::failure(
        cli::app(dir.path()).args(["login", "--project", "survey", "--identity", "id-bad"]),
        "invalid SSH private key",
    )
    .await;
    assert!(!err.contains("private-malformed"));
    assert_eq!(fs::read_to_string(&file).unwrap(), "private-malformed");
    for name in ["missing", "."] {
        cli::failure(
            cli::app(dir.path()).args(["login", "--project", "survey", "--identity", name]),
            "SSH private key",
        )
        .await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn private_files_reject_loose_permissions_and_symlinks() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let dir = tempfile::tempdir().unwrap();
    let path = support::identity(dir.path(), "owner");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(
        ssh::read_key(&path)
            .unwrap_err()
            .to_string()
            .contains("chmod 600")
    );
    let root = dir.path().join(".swarmit");
    fs::create_dir(&root).unwrap();
    let link = root.join("id_ed25519");
    let target = root.join("elsewhere");
    symlink(&target, &link).unwrap();
    cli::failure(
        cli::app(dir.path()).args(["login", "--project", "survey"]),
        "SSH private key",
    )
    .await;
    assert!(link.is_symlink());
    assert!(!target.exists());
}

#[tokio::test]
async fn concurrent_logins_never_overwrite_generated_keys() {
    let dir = tempfile::tempdir().unwrap();
    let login = || {
        let mut cmd = cli::app(dir.path());
        cmd.args([
            "login",
            "--master",
            "ssh://127.0.0.1:1",
            "--project",
            "survey",
        ]);
        cmd
    };
    let (mut a, mut b) = (login(), login());
    let (one, two) = tokio::join!(cli::output(&mut a), cli::output(&mut b));
    assert!(!one.status.success() && !two.status.success());
    let path = dir.path().join(".swarmit/id_ed25519");
    let key = ssh::read_key(&path).unwrap();
    let public = fs::read_to_string(path.with_extension("pub")).unwrap();
    assert_eq!(public.trim(), key.public_key().to_openssh().unwrap());
    assert!(!cli::output(&mut login()).await.status.success());
    assert_eq!(key.public_key(), ssh::read_key(&path).unwrap().public_key());
}
