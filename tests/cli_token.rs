use std::{
    fs,
    path::Path,
    process::{Command, Output},
};
use swarmit::access::{Authority, Credential};

fn command(dir: &Path) -> Command {
    let mut app = Command::new(env!("CARGO_BIN_EXE_swarmit"));
    app.current_dir(dir).env_remove("SWARMIT_TOKEN_FILE");
    app
}

fn create(dir: &Path, name: &str) -> Output {
    command(dir)
        .args(["token", "create", "--out", name])
        .output()
        .unwrap()
}

fn stdout(output: Output) -> String {
    assert!(output.status.success(), "{:?}", output.stderr);
    assert!(output.stderr.is_empty());
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn the_new_binary_creates_credentials_accepted_by_the_master() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owner.swarmit-token");
    let digest = stdout(create(dir.path(), "owner.swarmit-token"));
    let token = fs::read_to_string(&path).unwrap();
    assert_eq!(token.len(), 65);
    assert_eq!(digest.len(), 65);
    assert_ne!(token, digest);
    assert_eq!(
        Credential::from_token(token.strip_suffix('\n').unwrap())
            .unwrap()
            .sha256(),
        digest.trim()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o077, 0);
    }
    let config = serde_json::json!({"principals":[{
        "id":"owner","token_sha256":digest.trim(),
        "grants":[{"project_id":"survey","role":"admin"}]
    }]});
    Authority::new(["survey".into()], &serde_json::to_vec(&config).unwrap()).unwrap();
    let again = command(dir.path())
        .args(["token", "digest"])
        .env("SWARMIT_TOKEN_FILE", &path)
        .output()
        .unwrap();
    assert_eq!(stdout(again), digest);
    let collision = create(dir.path(), "owner.swarmit-token");
    assert!(!collision.status.success());
    assert!(collision.stdout.is_empty());
    assert_eq!(fs::read_to_string(&path).unwrap(), token);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    fs::create_dir(dir.path().join("private")).unwrap();
    assert_ne!(stdout(create(dir.path(), "private/slave")), digest);
}

#[test]
fn digest_accepts_one_line_and_never_echoes_invalid_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input");
    let digest = || {
        command(dir.path())
            .args(["token", "digest", "--token-file", "input"])
            .output()
            .unwrap()
    };
    let expected = Credential::from_token("example-value").unwrap();
    for end in ["", "\n", "\r\n"] {
        fs::write(&path, format!("example-value{end}")).unwrap();
        assert_eq!(stdout(digest()), format!("{}\n", expected.sha256()));
    }
    fs::write(&path, format!("{}\r\n", "a".repeat(4096))).unwrap();
    assert_eq!(stdout(digest()).len(), 65);
    for input in [
        vec![],
        b"private value".to_vec(),
        b"private\nsecond".to_vec(),
        b"private\n\n".to_vec(),
        b"private\r".to_vec(),
        b"private\xff".to_vec(),
        vec![b'a'; 4097],
        vec![b'z'; 64 * 1024],
    ] {
        fs::write(&path, input).unwrap();
        let err = digest();
        assert!(!err.status.success());
        assert!(err.stdout.is_empty());
        let diagnostic = String::from_utf8(err.stderr).unwrap();
        assert!(!diagnostic.contains("private"));
        assert!(diagnostic.len() < 512);
    }
}

#[cfg(unix)]
#[test]
fn token_creation_does_not_follow_a_dangling_link() {
    let dir = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink("elsewhere", dir.path().join("link")).unwrap();
    assert!(!create(dir.path(), "link").status.success());
    assert!(dir.path().join("link").is_symlink());
    assert!(!dir.path().join("elsewhere").exists());
}

#[test]
fn missing_and_non_regular_inputs_are_distinguished_before_reading() {
    let dir = tempfile::tempdir().unwrap();
    for (name, detail) in [
        ("absent", "cannot inspect token file"),
        (".", "expected a regular token file"),
    ] {
        let result = command(dir.path())
            .args(["token", "digest", "--token-file", name])
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        assert!(String::from_utf8(result.stderr).unwrap().contains(detail));
    }
    let result = create(dir.path(), ".");
    assert!(!result.status.success());
    assert!(
        String::from_utf8(result.stderr)
            .unwrap()
            .contains("file name")
    );
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn concurrent_enrollment_cannot_overwrite_the_winning_token() {
    let dir = tempfile::tempdir().unwrap();
    let results: Vec<_> = std::thread::scope(|scope| {
        let starters: Vec<_> = (0..8)
            .map(|_| scope.spawn(|| create(dir.path(), "shared")))
            .collect();
        starters.into_iter().map(|t| t.join().unwrap()).collect()
    });
    let successful: Vec<_> = results.iter().filter(|o| o.status.success()).collect();
    assert_eq!(successful.len(), 1);
    let file = fs::read_to_string(dir.path().join("shared")).unwrap();
    let digest = Credential::from_token(file.trim_end()).unwrap();
    assert_eq!(
        successful[0].stdout,
        format!("{}\n", digest.sha256()).as_bytes()
    );
    assert!(
        results
            .iter()
            .all(|o| o.status.success() || o.stdout.is_empty())
    );
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}
