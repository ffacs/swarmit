#![allow(dead_code)]

use serde_json::json;
use swarmit::{
    access::{Authority, Credential, Gateway},
    service::Master,
    store::{self, Store},
    writer::{Writer, WriterThread},
};
use tonic::Request;

pub fn key(id: &str) -> russh::keys::PrivateKey {
    use sha2::{Digest, Sha256};
    russh::keys::ssh_key::private::Ed25519Keypair::from_seed(&Sha256::digest(id).into()).into()
}
pub fn credential(id: &str) -> Credential {
    Credential::from_key(key(id).public_key())
}
pub fn keys(users: &[&str]) -> String {
    users
        .iter()
        .map(|id| format!("{} {id}\n", key(id).public_key().to_openssh().unwrap()))
        .collect()
}
pub fn identity(dir: &std::path::Path, id: &str) -> std::path::PathBuf {
    let path = dir.join(format!("id-{id}"));
    key(id)
        .write_openssh_file(&path, russh::keys::ssh_key::LineEnding::LF)
        .unwrap();
    path
}
pub fn host_pin(dir: &std::path::Path) -> String {
    let path = dir.join("conf/data/host_ed25519.pub");
    if path.exists() {
        swarmit::ssh::fingerprint(&russh::keys::PublicKey::read_openssh_file(&path).unwrap())
    } else {
        credential("host").sha256().to_owned()
    }
}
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
            "id":id, "key_sha256":credential(id).sha256(),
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
    // The test-only Tonic codec interceptor supplies this identity on raw loopback calls.
    req.extensions_mut().insert(credential(caller));
    req.metadata_mut()
        .insert("test-identity", caller.parse().unwrap());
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
                ..Default::default()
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
