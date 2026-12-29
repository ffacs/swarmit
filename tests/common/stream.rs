#![allow(dead_code)]

use std::time::Duration;

use crate::{common::*, support::*};
use sha2::{Digest, Sha256};
use swarmit::{
    access::Authority,
    rpc::{upload_attachment_request::Part, *},
    service::Master,
    writer::WriterThread,
};
use tonic::Status;

pub type Frame = Result<UploadAttachmentRequest, Status>;

pub struct Fixture {
    pub dir: tempfile::TempDir,
    pub clock: Clock,
    pub server: Master,
    pub authority: Authority,
    pub thread: WriterThread,
    pub a: Assignment,
}

pub async fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::default();
    let root = dir.path().join("files");
    let time = clock.clone();
    let (server, authority, _, thread) = setup(move || {
        let mut s = time.open(":memory:");
        s.enable_attachments(root, 1024 * 1024)?;
        let producer = add(&mut s, "producer", b"true", &[]);
        add(&mut s, "consumer", b"true", &[&producer]);
        Ok(s)
    })
    .await;
    let a = assigned(&server, "worker", "producer").await;
    Fixture {
        dir,
        clock,
        server,
        authority,
        thread,
        a,
    }
}

pub fn header(a: &Assignment, key: &str, data: &[u8]) -> UploadHeader {
    UploadHeader {
        project_id: a.project_id.clone(),
        request_id: key.into(),
        task_id: a.task_id.clone(),
        lease_id: a.lease_id.clone(),
        name: format!("{key}.bin"),
        size_bytes: data.len() as u64,
        sha256: Sha256::digest(data)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect(),
    }
}

pub fn frame(part: Part) -> Frame {
    Ok(UploadAttachmentRequest { part: Some(part) })
}
pub fn chunk(bytes: &[u8]) -> Frame {
    frame(Part::Chunk(bytes.to_vec()))
}

pub async fn upload(
    server: &Master,
    who: &str,
    h: &UploadHeader,
    data: &[&[u8]],
) -> Result<Attachment, Status> {
    let mut frames = vec![frame(Part::Header(h.clone()))];
    frames.extend(data.iter().map(|d| chunk(d)));
    server
        .upload_attachment(request(who, tokio_stream::iter(frames)))
        .await
        .map(tonic::Response::into_inner)
}

impl Fixture {
    pub async fn blobs(&self, count: usize) -> Vec<std::path::PathBuf> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let root = std::fs::read_dir(self.dir.path().join("files"))
                    .unwrap()
                    .next()
                    .unwrap()
                    .unwrap()
                    .path();
                let found = std::fs::read_dir(root)
                    .unwrap()
                    .map(|r| r.unwrap().path())
                    .filter(|p| p.extension().is_some_and(|e| e == "blob"))
                    .collect::<Vec<_>>();
                if found.len() == count {
                    return found;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap()
    }

    pub async fn publish(&self, attachments: &[&Attachment]) {
        let request_body = DeliverTaskRequest {
            task_id: self.a.task_id.clone(),
            lease_id: self.a.lease_id.clone(),
            project_id: self.a.project_id.clone(),
            request_id: "done".into(),
            outcome: Outcome::Success.into(),
            outputs: Some(b"null".to_vec()),
            attachment_ids: attachments
                .iter()
                .map(|a| a.attachment_id.clone())
                .collect(),
            ..Default::default()
        };
        let saved = self
            .server
            .deliver_task(request("worker", request_body))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(saved.status(), TaskState::Done);
    }
}
