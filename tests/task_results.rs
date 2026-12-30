#[path = "common/cli.rs"]
mod cli;
mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/stream.rs"]
mod stream;
#[path = "common/service.rs"]
mod support;

use std::fs;
use stream::*;
use support::*;
use swarmit::{rpc::*, service::rejection};
use tokio_stream::StreamExt;
use tonic::Code;

#[tokio::test]
async fn only_admins_can_read_published_files_and_revocation_stops_an_open_stream() {
    let f = fixture().await;
    let data = vec![11; 600_000];
    let file = upload(&f.server, "worker", &header(&f.a, "large", &data), &[&data])
        .await
        .unwrap();
    let read = GetTaskResultRequest {
        project_id: "survey".into(),
        request_id: "read".into(),
        task_id: f.a.task_id.clone(),
    };
    let get = DownloadTaskAttachmentRequest {
        project_id: "survey".into(),
        request_id: "file".into(),
        task_id: f.a.task_id.clone(),
        attachment_id: file.attachment_id.clone(),
    };
    let query = |who| f.server.get_task_result(request(who, read.clone()));
    let download = |who, body| f.server.download_task_attachment(request(who, body));
    assert_eq!(
        rejection(&query("owner").await.unwrap_err()).unwrap().code,
        "TASK_NOT_DONE"
    );
    let private = download("owner", get.clone()).await.err().unwrap();
    assert_eq!(rejection(&private).unwrap().code, "UNAVAILABLE_ATTACHMENT");
    f.publish(&[&file]).await;
    let result = query("owner").await.unwrap().into_inner();
    assert_eq!(result.outputs, b"null");
    assert_eq!(result.attachments, [file]);
    for who in ["member", "worker"] {
        assert_eq!(query(who).await.unwrap_err().code(), Code::PermissionDenied);
        assert_eq!(
            download(who, get.clone()).await.err().unwrap().code(),
            Code::PermissionDenied
        );
    }
    let consumer = assigned(&f.server, "next", "take").await;
    let wrong = DownloadTaskAttachmentRequest {
        task_id: consumer.task_id,
        ..get.clone()
    };
    assert_eq!(
        rejection(&download("owner", wrong).await.err().unwrap())
            .unwrap()
            .code,
        "UNAVAILABLE_ATTACHMENT"
    );
    let other = DownloadTaskAttachmentRequest {
        project_id: "library".into(),
        ..get.clone()
    };
    assert_eq!(
        download("owner", other).await.err().unwrap().code(),
        Code::PermissionDenied
    );
    let mut stream = download("owner", get).await.unwrap().into_inner();
    assert_eq!(
        stream.next().await.unwrap().unwrap().data,
        data[..256 * 1024]
    );
    f.authority.replace(&config("member")).unwrap();
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code(),
        Code::PermissionDenied
    );
    assert!(stream.next().await.is_none());
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn cli_preserves_json_and_download_order_and_verifies_all_files_before_publishing() {
    let f = fixture().await;
    let data = (0..700_000).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    let large = upload(&f.server, "worker", &header(&f.a, "large", &data), &[&data])
        .await
        .unwrap();
    let empty = upload(&f.server, "worker", &header(&f.a, "空白", &[]), &[])
        .await
        .unwrap();
    let outputs = b"  { \"count\":9007199254740993123456789 }\n";
    let id = f.a.task_id.as_str();
    let saved = f
        .server
        .deliver_task(request(
            "worker",
            DeliverTaskRequest {
                task_id: id.into(),
                lease_id: f.a.lease_id.clone(),
                project_id: "survey".into(),
                request_id: "save".into(),
                outcome: Outcome::Success.into(),
                outputs: Some(outputs.to_vec()),
                attachment_ids: vec![empty.attachment_id.clone(), large.attachment_id.clone()],
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let live = grpc::Running::start(f.server.clone()).await;
    let dir = f.dir.path();
    let owner = || cli::client(dir, &live.endpoint, "owner");
    let result = cli::success(owner().args(["task", "result", id, "--json"])).await;
    assert!(result.contains(std::str::from_utf8(outputs).unwrap()));
    let result: serde_json::Value = serde_json::from_str(&result).unwrap();
    assert_eq!(result["delivery_id"], saved.delivery_id);
    assert_eq!(
        result["integrated_revision"],
        saved.integrated_revision.unwrap()
    );
    assert_eq!(result["attachments"][0]["name"], empty.name);
    assert_eq!(result["attachments"][1]["sha256"], large.sha256);
    assert_eq!(result["artifacts"], serde_json::json!([]));
    assert!(!result.to_string().contains("storage_key"));
    let plain = cli::success(owner().args(["task", "result", id])).await;
    assert!(plain.contains(&large.name) && plain.contains(&large.sha256));
    cli::failure(owner().args(["task", "result", "absent"]), "MISSING_TASK").await;
    let cmd = ["task", "download", id, "--output", "results"];
    let target = dir.join("results");
    cli::failure(
        cli::client(dir, &live.endpoint, "member").args(cmd),
        "PermissionDenied",
    )
    .await;
    assert!(!target.exists());
    fs::create_dir(&target).unwrap();
    fs::write(target.join(&large.name), b"local").unwrap();
    cli::failure(owner().args(cmd), "refusing to overwrite").await;
    assert_eq!(fs::read(target.join(&large.name)).unwrap(), b"local");
    assert!(!target.join(&empty.name).exists());
    fs::remove_file(target.join(&large.name)).unwrap();
    #[cfg(unix)]
    {
        let link = target.join(&large.name);
        std::os::unix::fs::symlink(dir.join("missing"), &link).unwrap();
        cli::failure(owner().args(cmd), "refusing to overwrite").await;
        assert!(link.is_symlink());
        assert!(!dir.join("missing").exists());
        fs::remove_file(link).unwrap();
    }
    let blob = f
        .blobs(2)
        .await
        .into_iter()
        .find(|p| p.metadata().unwrap().len() > 0)
        .unwrap();
    fs::write(&blob, vec![0; data.len()]).unwrap();
    cli::failure(owner().args(cmd), "cannot download").await;
    assert_eq!(fs::read_dir(&target).unwrap().count(), 0);
    fs::write(&blob, &data).unwrap();
    let downloaded = cli::json(owner().args(cmd)).await;
    assert_eq!(downloaded["attachments"], result["attachments"]);
    assert_eq!(fs::read(target.join(empty.name)).unwrap(), b"");
    assert_eq!(fs::read(target.join(large.name)).unwrap(), data);
    assert_eq!(fs::read_dir(target).unwrap().count(), 2);
    live.close().await;
    f.thread.shutdown().await.unwrap();
}
