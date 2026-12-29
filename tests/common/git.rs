#![allow(dead_code)]
use git2::{ObjectFormat, Oid, Repository, RepositoryInitOptions, Signature};
use std::path::Path;

pub fn init(dir: &Path, format: ObjectFormat) -> Repository {
    let mut opts = RepositoryInitOptions::new();
    opts.object_format(format)
        .initial_head("main")
        .unwrap()
        .external_template(false);
    Repository::init_opts(dir, &opts).unwrap()
}

pub fn commit(repo: &Repository, tree: Oid) -> Oid {
    let author = Signature::now("Fixture", "fixture@example.test").unwrap();
    let parent = repo.head().ok().map(|head| head.peel_to_commit().unwrap());
    let parents = parent.iter().collect::<Vec<_>>();
    repo.commit(
        Some("HEAD"),
        &author,
        &author,
        "test",
        &repo.find_tree(tree).unwrap(),
        &parents,
    )
    .unwrap()
}

pub fn one_file(repo: &Repository, filename: &str, contents: &[u8], mode: i32) -> Oid {
    let mut tree = repo.treebuilder(None).unwrap();
    tree.insert(filename, repo.blob(contents).unwrap(), mode)
        .unwrap();
    commit(repo, tree.write().unwrap())
}

pub fn bare(location: &str) -> Repository {
    let path = url::Url::parse(location).unwrap().to_file_path().unwrap();
    Repository::open_bare(path).unwrap()
}

use swarmit::{
    artifact::Shared,
    store::{Access, Artifact, Grant, PinnedArtifact},
};
use tokio_util::sync::CancellationToken;

pub fn as_pin(a: Artifact) -> PinnedArtifact {
    PinnedArtifact {
        id: a.id,
        kind: a.kind,
        base_revision: a.revision,
        uri: a.uri,
    }
}

pub fn grant(access: Access, paths: &[&str]) -> Grant {
    Grant {
        id: "backend".into(),
        access,
        paths: paths.iter().map(|s| s.to_string()).collect(),
    }
}

pub fn backend(format: ObjectFormat) -> (tempfile::TempDir, Shared, PinnedArtifact) {
    let root = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let src = init(work.path(), format);
    let mut api = src.treebuilder(None).unwrap();
    api.insert("books.yaml", src.blob(b"query: title\n").unwrap(), 0o100644)
        .unwrap();
    api.insert("other", src.blob(b"internal").unwrap(), 0o100644)
        .unwrap();
    let mut tree = src.treebuilder(None).unwrap();
    tree.insert("api", api.write().unwrap(), 0o040000).unwrap();
    tree.insert("api-key", src.blob(b"unrelated").unwrap(), 0o100644)
        .unwrap();
    tree.insert("start", src.blob(b"#!/bin/sh\nexit 0\n").unwrap(), 0o100755)
        .unwrap();
    tree.insert("data.bin", src.blob(&[0, 255, 1, 0]).unwrap(), 0o100644)
        .unwrap();
    let id = commit(&src, tree.write().unwrap());
    let shared = Shared::open(&root).unwrap();
    let seed = shared
        .import_git(
            "library",
            "backend",
            Some((work.path(), &id.to_string())),
            &CancellationToken::new(),
        )
        .unwrap();
    (root, shared, as_pin(seed))
}
