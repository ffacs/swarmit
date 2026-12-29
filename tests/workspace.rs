use std::{fs, io::Read};
use swarmit::slave::{Error, Workspace};

#[test]
fn attempts_get_distinct_private_directories_and_nested_outputs() {
    let root = tempfile::tempdir().unwrap();
    let a = Workspace::create(root.path()).unwrap();
    let b = Workspace::create(root.path()).unwrap();
    assert_ne!(a.path(), b.path());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            a.path().metadata().unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
    let name = "charts/结果.txt";
    assert_eq!(Workspace::attachment_name(name).unwrap(), "结果.txt");
    fs::create_dir(a.path().join("charts")).unwrap();
    fs::write(a.path().join(name), b"results").unwrap();
    assert!(matches!(b.open_output(name), Err(Error::InvalidOutput)));
    let mut saved = String::new();
    a.open_output(name)
        .unwrap()
        .read_to_string(&mut saved)
        .unwrap();
    assert_eq!(saved, "results");
    let output = a.path().join(name);
    let mut permissions = output.metadata().unwrap().permissions();
    permissions.set_readonly(true);
    fs::set_permissions(output, permissions).unwrap();
    let (old, other) = (a.path().to_owned(), b.path().to_owned());
    a.close().unwrap();
    assert!(!old.exists());
    assert!(other.exists());
    drop(b);
    assert!(!other.exists());
}

#[test]
fn only_relative_names_and_single_link_regular_files_are_selectable() {
    let root = tempfile::tempdir().unwrap();
    let work = Workspace::create(root.path()).unwrap();
    let source = root.path().join("external");
    fs::write(&source, b"other").unwrap();
    fs::hard_link(&source, work.path().join("hard")).unwrap();
    fs::create_dir(work.path().join("directory")).unwrap();
    assert!(work.open_output("hard").is_err());
    assert!(matches!(
        work.open_output("hard/nested"),
        Err(Error::InvalidOutput)
    ));
    assert!(work.open_output("directory").is_err());
    assert!(work.open_output(source.to_str().unwrap()).is_err());
    for path in [
        "",
        ".",
        "..",
        "/x",
        "../external",
        "a/../x",
        "./data",
        "a//b",
        "d/",
        "a/./b",
        r"..\external",
        "a\0b",
        "a/   ",
        ".GiT/index",
    ] {
        assert!(matches!(
            Workspace::attachment_name(path),
            Err(Error::InvalidOutput)
        ));
        assert!(work.open_output(path).is_err());
    }
    work.close().unwrap();
    assert_eq!(fs::read(source).unwrap(), b"other");
}

#[cfg(unix)]
#[test]
fn rejects_links_at_every_level_and_never_reopens_a_replaced_file() {
    use rustix::fs::{CWD, Mode, mkfifoat};
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let work = Workspace::create(root.path()).unwrap();
    let outside = root.path().join("other");
    fs::create_dir(&outside).unwrap();
    let source = outside.join("file");
    fs::write(&source, b"external").unwrap();
    let nested = work.path().join("out");
    fs::create_dir(&nested).unwrap();
    symlink(&outside, nested.join("escape")).unwrap();
    symlink(&source, nested.join("link")).unwrap();
    symlink("out", work.path().join("alias")).unwrap();
    mkfifoat(CWD, nested.join("pipe"), Mode::RUSR | Mode::WUSR).unwrap();
    fs::write(nested.join("report"), b"own").unwrap();
    for path in ["out/escape/file", "out/link", "alias/report", "out/pipe"] {
        assert!(work.open_output(path).is_err());
    }
    let mut file = work.open_output("out/report").unwrap();
    fs::remove_file(nested.join("report")).unwrap();
    symlink(&source, nested.join("report")).unwrap();
    let mut bytes = vec![];
    file.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, b"own");
    assert!(work.open_output("out/report").is_err());
    work.close().unwrap();
    assert_eq!(fs::read(source).unwrap(), b"external");
}

#[cfg(unix)]
#[test]
fn sockets_are_not_selected_as_outputs() {
    use std::os::unix::net::UnixListener;
    // Keep below the platform's short sockaddr_un path length.
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let work = Workspace::create(root.path()).unwrap();
    let _socket = UnixListener::bind(work.path().join("s")).unwrap();
    assert!(matches!(work.open_output("s"), Err(Error::InvalidOutput)));
}

#[cfg(unix)]
#[test]
fn a_moved_root_is_neither_read_nor_cleaned_by_its_old_name() {
    let root = tempfile::tempdir().unwrap();
    for explicit in [false, true] {
        let work = Workspace::create(root.path()).unwrap();
        let destination = work.path().with_extension("moved");
        let file = work.path().join("new");
        fs::rename(work.path(), &destination).unwrap();
        fs::create_dir(work.path()).unwrap();
        fs::write(&file, b"replacement").unwrap();
        assert!(matches!(
            work.open_output("new"),
            Err(Error::WorkspaceChanged)
        ));
        if explicit {
            assert!(matches!(work.close(), Err(Error::WorkspaceChanged)));
        } else {
            drop(work);
        }
        assert_eq!(fs::read(file).unwrap(), b"replacement");
        assert!(destination.is_dir());
    }
}

#[cfg(unix)]
#[test]
fn cleanup_recovers_read_only_subdirectories_without_touching_link_targets() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let base = tempfile::tempdir().unwrap();
    let outside = base.path().join("private");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("stay"), b"keep").unwrap();
    fs::set_permissions(&outside, fs::Permissions::from_mode(0o555)).unwrap();
    for (explicit, mode) in [(false, 0o555), (true, 0o555), (true, 0)] {
        let work = Workspace::create(base.path()).unwrap();
        let original = work.path().to_owned();
        let cache = original.join("cache");
        let layer = cache.join("nested");
        fs::create_dir_all(&layer).unwrap();
        fs::write(layer.join("drop"), b"cached").unwrap();
        symlink(&outside, layer.join("outside")).unwrap();
        for directory in [&layer, &cache, &original] {
            fs::set_permissions(directory, fs::Permissions::from_mode(mode)).unwrap();
        }
        if explicit {
            work.close().unwrap();
        } else {
            drop(work);
        }
        assert!(!original.exists());
        assert_eq!(
            outside.metadata().unwrap().permissions().mode() & 0o777,
            0o555
        );
        assert_eq!(fs::read(outside.join("stay")).unwrap(), b"keep");
    }
    fs::set_permissions(&outside, fs::Permissions::from_mode(0o700)).unwrap();
}
