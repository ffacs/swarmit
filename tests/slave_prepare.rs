mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/prepared.rs"]
mod prepared;
#[path = "common/slave.rs"]
mod slave;
#[path = "common/stream.rs"]
mod stream;
#[path = "common/service.rs"]
mod support;

use prepared::{Assigned, local};
use std::{fs, sync::Arc};
use swarmit::{artifact, slave::Error};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn an_attempt_gets_only_its_pinned_reads_and_private_write_targets() {
    let f = Assigned::new().await;
    let (work, context) = f.prepare().await;
    assert_eq!(context["artifacts"].as_array().unwrap().len(), 6);
    assert_eq!(context["payload"]["name"], "unassigned");
    assert!(
        context["artifacts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["id"] != "unassigned")
    );
    for pin in &f.task.artifacts {
        let sent = context["artifacts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["id"] == pin.id)
            .unwrap();
        assert_eq!(sent["base_revision"].as_str(), pin.base_revision.as_deref());
    }
    let input = local(&work, &context, "responses");
    assert_eq!(fs::read(&input).unwrap(), b"responses");
    assert!(input.metadata().unwrap().permissions().readonly());
    let edit = local(&work, &context, "edit");
    assert_eq!(fs::read(&edit).unwrap(), b"edit");
    fs::write(edit, b"private edits").unwrap();
    for id in ["blind", "../counts"] {
        let path = local(&work, &context, id);
        assert!(!path.exists());
        fs::write(path, b"new").unwrap();
    }
    assert!(!f.scratch.join("counts").exists());
    let repo = local(&work, &context, "backend");
    assert!(!repo.join(".git").exists());
    assert!(!repo.join("other").exists());
    assert_eq!(fs::read(repo.join("api/books.yaml")).unwrap(), b"title");
    assert!(
        repo.join("api/books.yaml")
            .metadata()
            .unwrap()
            .permissions()
            .readonly()
    );
    fs::write(repo.join("api/examples"), b"local").unwrap();
    let blind = local(&work, &context, "frontend");
    assert_ne!(repo, blind);
    assert_eq!(fs::read_dir(blind).unwrap().count(), 0);
    let producer = f.task.inputs.keys().next().unwrap();
    let attachment = &context["input_attachments"][producer][0];
    assert_eq!(attachment["name"], "readme");
    assert_eq!(
        fs::read(work.path().join(attachment["path"].as_str().unwrap())).unwrap(),
        b"chart"
    );
    let (next, second) = f.prepare().await;
    assert_ne!(next.path(), work.path());
    assert_eq!(fs::read(local(&next, &second, "edit")).unwrap(), b"edit");
    assert!(!local(&next, &second, "blind").exists());
    assert_eq!(
        fs::read(local(&next, &second, "backend").join("api/examples")).unwrap(),
        b"example"
    );
    work.close().await.unwrap();
    next.close().await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn an_unavailable_or_corrupt_pin_cannot_leave_inputs_for_another_attempt() {
    let mut f = Assigned::new().await;
    let token = CancellationToken::new();
    let err = f
        .worker
        .prepare_inputs(f.task.clone(), &f.scratch, None, &token)
        .await;
    assert!(matches!(err, Err(Error::MissingShared)));
    let pin = Arc::get_mut(&mut f.task)
        .unwrap()
        .artifacts
        .iter_mut()
        .find(|p| p.id == "responses")
        .unwrap();
    pin.base_revision = Some("0".repeat(64));
    let result = f
        .worker
        .prepare_inputs(f.task.clone(), &f.scratch, Some(f.shared.clone()), &token)
        .await;
    assert!(matches!(
        result,
        Err(Error::Artifact(artifact::Error::InvalidRevision))
    ));
    token.cancel();
    let cancelled = f
        .worker
        .prepare_inputs(f.task.clone(), &f.scratch, Some(f.shared.clone()), &token)
        .await;
    assert!(matches!(cancelled, Err(Error::Cancelled)));
    f.close().await;
}

#[tokio::test]
async fn a_lost_mount_precedes_download_and_a_denied_download_removes_the_whole_workspace() {
    let mut f = Assigned::new().await;
    let cancel = CancellationToken::new();
    let input = &mut Arc::get_mut(&mut f.task)
        .unwrap()
        .input_attachments
        .values_mut()
        .next()
        .unwrap()[0];
    input.attachment_id = "not-authorized".into();
    let mount = f.root.path().join("shared");
    let moved = f.root.path().join("moved");
    fs::rename(&mount, &moved).unwrap();
    let attempt = || {
        f.worker
            .prepare_inputs(f.task.clone(), &f.scratch, Some(f.shared.clone()), &cancel)
    };
    assert!(matches!(
        attempt().await,
        Err(Error::Artifact(artifact::Error::Io(_)))
    ));
    assert_eq!(fs::read_dir(&f.scratch).unwrap().count(), 0);
    fs::rename(moved, mount).unwrap();
    let Err(Error::Rpc(status)) = attempt().await else {
        panic!("expected the Master to reject an unassigned attachment");
    };
    assert_eq!(
        swarmit::service::rejection(&status).unwrap().code,
        "UNAVAILABLE_ATTACHMENT"
    );
    assert_eq!(fs::read_dir(&f.scratch).unwrap().count(), 0);
    f.close().await;
}

#[tokio::test]
async fn an_attachment_only_assignment_needs_no_shared_mount() {
    let f = stream::fixture().await;
    let header = stream::header(&f.a, "image", b"chart");
    let file = stream::upload(&f.server, "worker", &header, &[b"chart"])
        .await
        .unwrap();
    f.publish(&[&file]).await;
    let live = grpc::Running::start(f.server).await;
    let worker = slave::remote(&live, "next").await;
    let task = slave::take(&worker, "claim").await.task;
    let dir = tempfile::tempdir().unwrap();
    let (work, request) = worker
        .prepare_inputs(Arc::new(task), dir.path(), None, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(fs::read_dir(work.path()).unwrap().count(), 1);
    assert!(request.context.contains(&file.attachment_id));
    assert!(request.context.contains("\"artifacts\":[]"));
    work.close().await.unwrap();
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    live.close().await;
    f.thread.shutdown().await.unwrap();
}
