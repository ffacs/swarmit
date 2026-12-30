#[path = "common/service.rs"]
mod support;
#[path = "common/web.rs"]
mod web;

use axum::{
    body::{Body, to_bytes},
    http::{Request, header},
};
use swarmit::store::Store;
use tower::ServiceExt;

#[tokio::test]
async fn the_workspace_serves_only_its_embedded_files_alongside_the_api() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = web::api(&auth, &writer);
    let get = |path| {
        app.clone()
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
    };
    let js = "text/javascript; charset=utf-8";
    for (path, mime, source) in [
        (
            "/",
            "text/html; charset=utf-8",
            include_str!("../web/index.html"),
        ),
        (
            "/style.css",
            "text/css; charset=utf-8",
            include_str!("../web/style.css"),
        ),
        (
            "/favicon.svg",
            "image/svg+xml; charset=utf-8",
            include_str!("../web/favicon.svg"),
        ),
        ("/app.mjs", js, include_str!("../web/app.mjs")),
        ("/graph.mjs", js, include_str!("../web/graph.mjs")),
        ("/timeline.mjs", js, include_str!("../web/timeline.mjs")),
        ("/project.mjs", js, include_str!("../web/project.mjs")),
        ("/api.mjs", js, include_str!("../web/api.mjs")),
    ] {
        let response = get(path).await.unwrap();
        assert_eq!(response.status(), 200, "{path}");
        let headers = response.headers();
        assert_eq!(headers[header::CONTENT_TYPE], mime);
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
        if path == "/" {
            let policy = headers[header::CONTENT_SECURITY_POLICY].to_str().unwrap();
            assert!(policy.contains("default-src 'self'"));
            assert!(policy.contains("frame-ancestors 'none'"));
        }
        let bytes = to_bytes(response.into_body(), source.len()).await.unwrap();
        assert!(bytes.as_ref() == source.as_bytes(), "{path}");
    }
    assert_eq!(get("/Cargo.toml").await.unwrap().status(), 404);
    assert_eq!(get("/api").await.unwrap().status(), 405);
    assert_eq!(web::status(&app, "member").await["role"], "member");
    thread.shutdown().await.unwrap();
}
