mod common;
#[path = "common/stream.rs"]
mod stream;
#[path = "common/service.rs"]
mod support;
#[path = "common/web.rs"]
mod web;

use axum::{body::to_bytes, http::header};
use common::*;
use http_body_util::BodyExt;
use serde_json::json;
use swarmit::{
    access::Gateway,
    rpc::{DeliverTaskRequest, Outcome},
    service::ResponseLimit,
    store::Store,
};
use tower::ServiceExt;

#[tokio::test]
async fn web_publishes_exact_result_text_and_bounded_file_pages_only_to_current_admins() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("objects");
    let (server, auth, writer, thread) = support::setup(move || {
        let mut s = Store::open(":memory:")?;
        s.enable_attachments(path, 1024 * 1024)?;
        let id = add(&mut s, "producer", b"true", &[]);
        add(&mut s, "blocked", b"false", &[&id]);
        Ok(s)
    })
    .await;
    let app = web::api(&auth, &writer);
    let small = swarmit::web::router(
        Gateway::new(writer.clone(), auth.clone()),
        ResponseLimit::new(1024).unwrap(),
    );
    let a = support::assigned(&server, "worker", "take").await;
    let id = &a.task_id;
    let read = json!({"method":"GetTaskResult","task_id":id});
    let list = |offset| json!({"method":"ListTaskAttachments","task_id":id,"offset":offset});
    let data = vec![73u8; 600_000];
    let mut files = vec![];
    for i in 0..10 {
        let bytes = if i == 0 { &data[..] } else { &[] };
        let header = stream::header(&a, &format!("摘要{i}"), bytes);
        files.push(
            stream::upload(&server, "worker", &header, &[bytes])
                .await
                .unwrap(),
        );
    }
    let download = |index: usize| json!({"method":"DownloadTaskAttachment","task_id":id,"attachment_id":files[index].attachment_id});
    for op in [read.clone(), list(0)] {
        assert_eq!(
            web::call(&app, "owner", "peek", op, 409).await["code"],
            "TASK_NOT_DONE"
        );
    }
    assert_eq!(
        web::call(&app, "owner", "peek", download(0), 409).await["code"],
        "UNAVAILABLE_ATTACHMENT"
    );
    let raw = format!(
        "  {{ \"big\":18446744073709551616000, \"message\":\"{}\" }}\n",
        "a".repeat(2048)
    );
    server
        .deliver_task(support::request(
            "worker",
            DeliverTaskRequest {
                project_id: "survey".into(),
                request_id: "ok".into(),
                task_id: id.clone(),
                lease_id: a.lease_id,
                outcome: Outcome::Success.into(),
                outputs: Some(raw.as_bytes().to_vec()),
                attachment_ids: files.iter().map(|f| f.attachment_id.clone()).collect(),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    for who in ["member", "worker"] {
        for op in [read.clone(), list(0), download(0)] {
            web::call(&app, who, "no", op, 403).await;
        }
    }
    let result = web::call(&app, "owner", "read", read.clone(), 200).await;
    assert_eq!(result["result"]["outputs_json"], raw);
    assert!(result["result"].get("attachments").is_none());
    assert_eq!(
        web::call(&small, "owner", "read", read, 422).await["code"],
        "RESPONSE_TOO_LARGE"
    );
    let mut offset = 0;
    let mut pages = 0;
    loop {
        let output = web::call(&small, "owner", "page", list(offset), 200).await;
        let page = &output["result"];
        assert_eq!(page["task_id"], *id);
        let entries = page["attachments"].as_array().unwrap();
        assert!(!entries.is_empty());
        for file in entries {
            assert_eq!(file["name"], files[offset].name);
            assert_eq!(file["size_bytes"], files[offset].size_bytes.to_string());
            assert_eq!(file["sha256"], files[offset].sha256);
            assert!(file.get("storage_key").is_none());
            offset += 1;
        }
        pages += 1;
        if !page["has_more"].as_bool().unwrap() {
            break;
        }
    }
    assert!(pages > 1);
    assert_eq!(offset, files.len());
    let wrong = support::assigned(&server, "next", "child").await;
    let mut other = download(0);
    other["task_id"] = json!(wrong.task_id);
    web::call(&app, "owner", "wrong", other, 409).await;
    for index in [0, 1] {
        let response = small
            .clone()
            .oneshot(web::request("owner", "file", download(index)))
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/octet-stream"
        );
        assert_eq!(
            response.headers()[header::CONTENT_DISPOSITION],
            "attachment"
        );
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&bytes[..], if index == 0 { &data[..] } else { &[] });
    }
    let mut body = app
        .oneshot(web::request("owner", "stream", download(0)))
        .await
        .unwrap()
        .into_body();
    assert_eq!(
        body.frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap()
            .len(),
        256 * 1024
    );
    auth.replace(&support::config("member")).unwrap();
    assert!(body.frame().await.unwrap().is_err());
    thread.shutdown().await.unwrap();
}
