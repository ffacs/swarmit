use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
};

use crate::common::*;
use swarmit::store::*;

pub fn header(a: &Assignment, name: &str, data: &[u8]) -> UploadHeader {
    UploadHeader {
        binding: a.binding.clone(),
        name: name.into(),
        size_bytes: data.len() as u64,
        sha256: Sha256::digest(data)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<Vec<_>>()
            .join(""),
    }
}

pub fn fixture() -> (tempfile::TempDir, Clock, Store, Assignment) {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::default();
    let mut s = reopen(&dir, &clock);
    add(&mut s, "producer", b"true", &[]);
    let a = claim(&mut s, "one", "claim");
    (dir, clock, s, a)
}

pub fn reopen(dir: &tempfile::TempDir, clock: &Clock) -> Store {
    let mut s = clock.open(dir.path().join("state.db"));
    s.enable_attachments(dir.path().join("files"), 1024)
        .unwrap();
    s
}

pub fn area(root: &Path) -> PathBuf {
    fs::read_dir(root.join("files"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path()
}

pub fn blobs(dir: &tempfile::TempDir) -> Vec<PathBuf> {
    fs::read_dir(area(dir.path()))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|s| s == "blob"))
        .collect()
}

pub fn send(
    s: &mut Store,
    call: Call<'_>,
    header: UploadHeader,
    chunks: &[&[u8]],
) -> Result<Attachment> {
    let mut upload = s.begin_upload(call, header)?;
    for chunk in chunks {
        upload.write_chunk(chunk)?;
    }
    s.commit_upload(call, upload.finish()?)
}
