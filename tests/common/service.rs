#![allow(dead_code)]

use serde_json::json;
use swarmit::{
    access::{Authority, Credential, Gateway},
    service::Master,
    store::{self, Store},
    writer::{Writer, WriterThread},
};
use tonic::Request;

pub fn config(owner_role: &str) -> Vec<u8> {
    let users = [
        ("owner", owner_role),
        ("member", "member"),
        ("other", "member"),
        ("worker", "slave"),
        ("next", "slave"),
    ]
    .into_iter()
    .map(|(id, role)| {
        json!({
            "id":id, "token_sha256":Credential::from_token(&format!("test-{id}")).unwrap().sha256(),
            "grants":[{"project_id":"survey","role":role}]
        })
    })
    .collect::<Vec<_>>();
    serde_json::to_vec(&json!({"principals":users})).unwrap()
}

pub async fn setup(
    open: impl FnOnce() -> store::Result<Store> + Send + 'static,
) -> (Master, Authority, Writer, WriterThread) {
    let auth = Authority::new(["survey".into(), "library".into()], &config("admin")).unwrap();
    let (writer, thread) = Writer::start(open).await.unwrap();
    let master = Master::new(Gateway::new(writer.clone(), auth.clone()));
    (master, auth, writer, thread)
}

pub fn request<T>(caller: &str, message: T) -> Request<T> {
    let mut req = Request::new(message);
    req.metadata_mut().insert(
        "authorization",
        format!("Bearer test-{caller}").parse().unwrap(),
    );
    req
}

pub async fn assigned(server: &Master, who: &str, key: &str) -> swarmit::rpc::Assignment {
    use swarmit::rpc::{ClaimTaskRequest, claim_task_response::Result as Poll};
    let poll = server
        .claim_task(request(
            who,
            ClaimTaskRequest {
                project_id: "survey".into(),
                request_id: key.into(),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .result
        .unwrap();
    match poll {
        Poll::Assigned(task) => *task,
        other => panic!("expected an assignment, got {other:?}"),
    }
}
