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
        attachment_offset: None,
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

#[tokio::test]
async fn downloading_pages_works_when_neither_the_result_nor_the_full_manifest_fits() {
    use swarmit::service::ResponseLimit;
    let f = fixture().await;
    let mut ids = vec![];
    for n in 0..12 {
        let data = [n; 3];
        let h = header(&f.a, &format!("file-{n}"), &data);
        let file = upload(&f.server, "worker", &h, &[&data]).await.unwrap();
        ids.push(file.attachment_id);
    }
    let id = f.a.task_id.as_str();
    let mut read = GetTaskResultRequest {
        project_id: "survey".into(),
        task_id: id.into(),
        request_id: "files".into(),
        attachment_offset: Some(0),
    };
    let small = f
        .server
        .clone()
        .with_response_limit(ResponseLimit::new(1024).unwrap());
    let err = small
        .get_task_result(request("owner", read.clone()))
        .await
        .unwrap_err();
    assert_eq!(rejection(&err).unwrap().code, "TASK_NOT_DONE");
    let saved = small
        .deliver_task(request(
            "worker",
            DeliverTaskRequest {
                project_id: "survey".into(),
                request_id: "done".into(),
                task_id: id.into(),
                lease_id: f.a.lease_id.clone(),
                outcome: Outcome::Success.into(),
                outputs: Some(format!(r#""{}""#, "y".repeat(2048)).into_bytes()),
                attachment_ids: ids.clone(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(saved.status(), TaskState::Done);
    let mut live = grpc::Running::start(small).await;
    let denied = live
        .client
        .get_task_result(request("member", read.clone()))
        .await
        .unwrap_err();
    assert_eq!(denied.code(), Code::PermissionDenied);
    let page = live
        .client
        .get_task_result(request("owner", read.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(page.outputs.is_empty() && page.artifacts.is_empty() && page.has_more_attachments);
    assert!(!page.attachments.is_empty());
    read.attachment_offset = None;
    assert_eq!(
        live.client
            .get_task_result(request("owner", read))
            .await
            .unwrap_err()
            .code(),
        Code::OutOfRange
    );
    let dir = f.dir.path();
    let result = cli::json(
        cli::client(dir, &live.endpoint, "owner").args(["task", "download", id, "--output", "out"]),
    )
    .await;
    let files = result["attachments"].as_array().unwrap();
    assert_eq!(files.len(), ids.len());
    for (n, file) in files.iter().enumerate() {
        assert_eq!(file["attachment_id"], ids[n]);
        assert_eq!(
            fs::read(dir.join(format!("out/file-{n}.bin"))).unwrap(),
            [n as u8; 3]
        );
    }
    live.close().await;
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn result_supports_output_truncation_and_read_attachment_previews_text_and_binary() {
    let f = fixture().await;
    let text_bytes = "第一行报告\n第二行详细内容\n".as_bytes();
    let bin_bytes = [0u8, 159, 146, 150, 255];
    let mut report_header = header(&f.a, "brief", text_bytes);
    report_header.name = "brief.txt".into();
    let report = upload(&f.server, "worker", &report_header, &[text_bytes])
        .await
        .unwrap();
    let binary = upload(
        &f.server,
        "worker",
        &header(&f.a, "raw", &bin_bytes),
        &[&bin_bytes],
    )
    .await
    .unwrap();
    let big_outputs = format!(r#"{{"summary":"{}"}}"#, "x".repeat(200));
    let id = f.a.task_id.as_str();
    f.server
        .deliver_task(request(
            "worker",
            DeliverTaskRequest {
                task_id: id.into(),
                lease_id: f.a.lease_id.clone(),
                project_id: "survey".into(),
                request_id: "save".into(),
                outcome: Outcome::Success.into(),
                outputs: Some(big_outputs.clone().into_bytes()),
                attachment_ids: vec![report.attachment_id.clone(), binary.attachment_id.clone()],
                ..Default::default()
            },
        ))
        .await
        .unwrap();

    let live = grpc::Running::start(f.server.clone()).await;
    let dir = f.dir.path();
    let owner = || cli::client(dir, &live.endpoint, "owner");

    // --max-output-bytes truncates large outputs cleanly
    let truncated =
        cli::json(owner().args(["task", "result", id, "--max-output-bytes", "24"])).await;
    assert_eq!(truncated["outputs_truncated"], true);
    assert_eq!(truncated["outputs_total_bytes"], big_outputs.len());
    assert_eq!(truncated["outputs_preview"].as_str().unwrap().len(), 24);
    assert!(truncated.get("outputs").is_none());

    // Read full UTF-8 attachment by filename
    let full_text = cli::json(owner().args(["task", "read-attachment", id, "brief.txt"])).await;
    assert_eq!(full_text["encoding"], "utf-8");
    assert_eq!(full_text["truncated"], false);
    assert_eq!(full_text["content"], "第一行报告\n第二行详细内容\n");

    // Read truncated UTF-8 attachment without splitting multi-byte characters
    let partial = cli::json(owner().args([
        "task",
        "read-attachment",
        id,
        &report.attachment_id,
        "--max-bytes",
        "7",
    ]))
    .await;
    assert_eq!(partial["encoding"], "utf-8");
    assert_eq!(partial["truncated"], true);
    assert_eq!(partial["content"], "第一");
    assert_eq!(partial["bytes_returned"], 6);

    // Binary attachment is safely detected without dumping garbage
    let bin = cli::json(owner().args(["task", "read-attachment", id, "raw.bin"])).await;
    assert_eq!(bin["encoding"], "binary");
    assert!(bin["content"].is_null());

    // Missing attachment returns clear structured error
    cli::failure(
        owner().args(["task", "read-attachment", id, "missing.txt"]),
        "UNAVAILABLE_ATTACHMENT",
    )
    .await;

    // Batch results handles mix of DONE and missing tasks without aborting
    let batch = cli::json(owner().args([
        "task",
        "results",
        id,
        "absent-task",
        "--max-output-bytes",
        "20",
    ]))
    .await;
    let items = batch["results"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["task_id"], id);
    assert_eq!(items[0]["ok"], true);
    assert_eq!(items[0]["result"]["outputs_truncated"], true);
    assert_eq!(items[1]["task_id"], "absent-task");
    assert_eq!(items[1]["ok"], false);
    assert_eq!(items[1]["error"]["code"], "MISSING_TASK");

    live.close().await;
    f.thread.shutdown().await.unwrap();
}
