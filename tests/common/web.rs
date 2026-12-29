//! Exercise the real Axum router with the same gateway as the gRPC fixture.
#![allow(dead_code)]
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, header},
};
use serde_json::{Value, json};
use swarmit::{
    access::{Authority, Gateway},
    service::DEFAULT_RESPONSE_BYTES,
    writer::Writer,
};
use tower::ServiceExt;

pub fn api(auth: &Authority, writer: &Writer) -> Router {
    swarmit::web::router(
        Gateway::new(writer.clone(), auth.clone()),
        DEFAULT_RESPONSE_BYTES,
    )
}

pub fn request(who: &str, id: &str, operation: Value) -> Request<Body> {
    let body = json!({"project_id":"survey","request_id":id,"operation":operation});
    raw(who, body.to_string())
}

pub fn raw(who: &str, body: impl Into<Body>) -> Request<Body> {
    Request::post("/api")
        .header(header::HOST, "127.0.0.1:7330")
        .header(header::ORIGIN, "http://127.0.0.1:7330")
        .header("sec-fetch-site", "same-origin")
        .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
        .header(header::AUTHORIZATION, format!("Bearer test-{who}"))
        .body(body.into())
        .unwrap()
}

pub async fn run(app: &Router, input: Request<Body>, code: u16) -> Value {
    let response = app.clone().oneshot(input).await.unwrap();
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(
        response.headers()[header::X_CONTENT_TYPE_OPTIONS],
        "nosniff"
    );
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    assert!(
        !response
            .headers()
            .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
    );
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(status, code, "{}", String::from_utf8_lossy(&bytes));
    serde_json::from_slice(&bytes).unwrap()
}

pub async fn call(app: &Router, who: &str, id: &str, op: Value, code: u16) -> Value {
    run(app, request(who, id, op), code).await
}

pub async fn status(app: &Router, who: &str) -> Value {
    call(app, who, "view", json!({"method":"GetProjectStatus"}), 200).await
}
