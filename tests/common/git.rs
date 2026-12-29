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
