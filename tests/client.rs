mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/stream.rs"]
mod stream;
#[path = "common/service.rs"]
mod support;

use std::time::Duration;
use swarmit::{
    rpc::*,
    service::{Client, DEFAULT_RESPONSE_BYTES, rejection, retryable},
    store::Store,
};
use tokio::time::Instant;
use tonic::{Code, Response, Status, transport::Channel};

fn idle() -> Channel {
    Channel::from_static("http://127.0.0.1:1").connect_lazy()
}

async fn connect(live: &grpc::Running, token: &str) -> Client {
    let channel = Channel::from_shared(live.endpoint.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    Client::new(channel, DEFAULT_RESPONSE_BYTES, token).unwrap()
}

#[tokio::test]
async fn credentials_stay_at_the_transport_boundary_including_streams() {
    use upload_attachment_request::Part;
    for invalid in ["", " test", "test\n", "test fail", "===", "a,b"] {
        let error = Client::new(idle(), DEFAULT_RESPONSE_BYTES, invalid).unwrap_err();
        assert_eq!(error.to_string(), "authentication required");
    }
    let f = stream::fixture().await;
    let live = grpc::Running::start(f.server.clone()).await;
    let client = connect(&live, "test-worker").await;
    assert!(!format!("{client:?}").contains("test-worker"));
    assert!(!format!("{:?}", client.stream()).contains("test-worker"));
    let header = stream::header(&f.a, "chart", b"abc");
    let chunks = [Part::Header(header), Part::Chunk(b"abc".to_vec())]
        .map(|part| UploadAttachmentRequest { part: Some(part) });
    let descriptor = client
        .stream()
        .upload_attachment(tokio_stream::iter(chunks))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(descriptor.size_bytes, 3);
    let conflicting = client
        .stream()
        .claim_task(support::request(
            "next",
            ClaimTaskRequest {
                project_id: "survey".into(),
                request_id: "bound".into(),
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(conflicting.code(), Code::InvalidArgument);
    live.close().await;
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_lost_response_after_commit_creates_one_requirement_and_reuses_the_receipt() {
    let (master, _, _, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let client = connect(&live, "test-member").await;
    let submit = SubmitRequirementRequest {
        project_id: "survey".into(),
        request_id: "save".into(),
        goal: "Count responses".into(),
    };
    let mut attempts = 0;
    let accepted = client
        .unary(&submit, |mut stub, request| {
            assert_eq!(request.get_ref(), &submit);
            assert!(!request.metadata().contains_key("authorization"));
            attempts += 1;
            let lost = attempts == 1;
            async move {
                let reply = stub.submit_requirement(request).await?;
                if lost {
                    return Err(Status::unavailable("connection closed"));
                }
                Ok(reply)
            }
        })
        .await
        .unwrap()
        .body;
    assert_eq!(attempts, 2);
    let check = GetProjectStatusRequest {
        project_id: "survey".into(),
        request_id: "read".into(),
        requirement_id: None,
    };
    let current = client
        .unary(&check, |mut stub, request| async move {
            stub.get_project_status(request).await
        })
        .await
        .unwrap()
        .body;
    assert_eq!(current.requirements.len(), 1);
    assert_eq!(
        current.requirements[0].requirement_id,
        accepted.requirement_id
    );

    let mut changed = submit;
    changed.goal.push('!');
    let conflict = client
        .unary(&changed, |mut stub, request| {
            attempts += 1;
            async move { stub.submit_requirement(request).await }
        })
        .await
        .unwrap_err();
    assert_eq!(attempts, 3);
    assert_eq!(rejection(&conflict).unwrap().code, "REQUEST_CONFLICT");
    assert!(!retryable(&conflict));
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn retry_uses_the_successful_send_time_and_stops_after_a_bounded_number_of_attempts() {
    let client = Client::new(idle(), DEFAULT_RESPONSE_BYTES, "unused").unwrap();
    let start = Instant::now();
    let mut attempts = 0;
    let reply = client
        .unary(&"stable-id", |_, request| {
            attempts += 1;
            let n = attempts;
            async move {
                assert_eq!(*request.get_ref(), "stable-id");
                assert!(request.metadata().contains_key("grpc-timeout"));
                match n {
                    1 => std::future::pending().await,
                    2 => Err(Status::unavailable("temporary")),
                    _ => Ok(Response::new(true)),
                }
            }
        })
        .await
        .unwrap();
    assert!(reply.body);
    assert!(reply.sent_at.duration_since(start) >= Duration::from_millis(30300));
    assert_eq!(attempts, 3);
    for (code, expected) in [
        (Code::DeadlineExceeded, 3),
        (Code::Unavailable, 3),
        (Code::Cancelled, 3),
        (Code::Aborted, 3),
        (Code::Unknown, 3),
        (Code::Internal, 3),
        (Code::PermissionDenied, 1),
        (Code::Unauthenticated, 1),
        (Code::ResourceExhausted, 1),
        (Code::InvalidArgument, 1),
    ] {
        let mut attempts = 0;
        let error = client
            .unary(&(), |_, _| {
                attempts += 1;
                std::future::ready(Err::<Response<()>, _>(Status::new(code, "stop")))
            })
            .await
            .unwrap_err();
        assert_eq!(error.code(), code);
        assert_eq!(attempts, expected);
    }
    let mut status = Status::aborted("business refusal");
    status.metadata_mut().insert_bin(
        "swarmit-rejection-bin",
        tonic::metadata::MetadataValue::from_bytes(&[0xff]),
    );
    assert!(rejection(&status).is_none());
    assert!(!retryable(&status));
}

#[tokio::test(start_paused = true)]
async fn the_lease_deadline_caps_backoff_and_in_flight_time() {
    let client = Client::new(idle(), DEFAULT_RESPONSE_BYTES, "unused").unwrap();
    for blocked in [false, true] {
        let end = Instant::now() + Duration::from_millis(100);
        let mut count = 0;
        let status = client
            .unary_until(&(), Some(end), |_, _| {
                count += 1;
                async move {
                    if blocked {
                        std::future::pending::<()>().await;
                    }
                    Err::<Response<()>, _>(Status::unavailable("disconnected"))
                }
            })
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded);
        assert_eq!(count, 1);
        assert!(Instant::now() >= end && Instant::now() - end < Duration::from_millis(5));
    }
}
