mod common;
#[path = "common/service.rs"]
mod support;
#[path = "common/web.rs"]
mod web;

use common::*;
use serde_json::{Value, json};
use swarmit::store::*;
use web::*;

async fn updates(app: &axum::Router, since: &Value) -> Value {
    call(
        app,
        "member",
        "poll",
        json!({"method":"GetProjectStatus","updates":true,"since":since}),
        200,
    )
    .await["result"]
        .take()
}

#[tokio::test]
async fn polls_are_independent_and_completion_updates_children_without_changing_graph_version() {
    let clock = Clock::default();
    let time = clock.clone();
    let (_, auth, writer, thread) = support::setup(move || Ok(clock.open(":memory:"))).await;
    let app = api(&auth, &writer);
    let (root, child) = writer
        .call(|s| {
            let root = add(s, "one", b"true", &[]);
            let child = add(s, "two", b"null", &[&root]);
            add(s, "other", b"false", &[]);
            Ok((root, child))
        })
        .await
        .unwrap();
    let baseline = updates(&app, &Value::Null).await;
    assert_eq!(baseline["delta"], false);
    assert_eq!(
        baseline["tasks"],
        status(&app, "member").await["result"]["tasks"]
    );
    let cursor = &baseline["cursor"];
    let idle = updates(&app, cursor).await;
    assert_eq!(idle["tasks"], json!([]));
    assert_eq!(idle["cursor"], *cursor);
    assert_eq!(idle["delta"], true);
    let first = writer
        .call(|s| Ok(claim(s, "worker", "start")))
        .await
        .unwrap();
    let claimed = updates(&app, cursor).await;
    assert_eq!(claimed["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(claimed["tasks"][0]["task_id"], root);
    assert_eq!(claimed["tasks"][0]["status"], "RUNNING");
    assert_eq!(claimed["graph_version"], baseline["graph_version"]);
    writer
        .call(move |s| s.renew_lease(slave("worker", "renew"), &first.binding))
        .await
        .unwrap();
    assert_eq!(updates(&app, &claimed["cursor"]).await["tasks"], json!([]));
    time.set(101);
    let expired = updates(&app, &claimed["cursor"]).await;
    assert_eq!(expired["tasks"][0]["status"], "PENDING");
    writer
        .call(|s| {
            let retry = claim(s, "worker", "again");
            Ok(success(s, "worker", "ok", &retry, b"42"))
        })
        .await
        .unwrap();
    let newest = updates(&app, &expired["cursor"]).await;
    assert_eq!(newest["tasks"].as_array().unwrap().len(), 2);
    assert_eq!(newest["tasks"][0]["status"], "DONE");
    assert_eq!(newest["tasks"][1]["task_id"], child);
    assert_eq!(newest["tasks"][1]["node_version"], "1");
    assert_eq!(newest["tasks"][1]["unfinished"], json!([]));
    assert_eq!(updates(&app, cursor).await, newest);
    let reset = updates(&app, &json!("old-writer.42")).await;
    assert_eq!(reset["delta"], false);
    assert_eq!(
        reset["tasks"],
        status(&app, "member").await["result"]["tasks"]
    );
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn rollbacks_leave_no_marker_and_retirement_also_updates_historical_links() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let initial = updates(&app, &Value::Null).await;
    writer
        .call(|s| {
            let task = BatchTask {
                id: "self".into(),
                name: None,
                task: NewTask {
                    depends_on: vec!["self".into()],
                    payload: b"null".to_vec(),
                    scope: vec![],
                },
            };
            assert!(matches!(
                s.add_tasks(admin("rejected"), &[task]),
                Err(Error::Rejected(Rejection::Cycle))
            ));
            Ok(())
        })
        .await
        .unwrap();
    let idle = updates(&app, &initial["cursor"]).await;
    assert_eq!(idle["cursor"], initial["cursor"]);
    assert_eq!(idle["tasks"], json!([]));
    let parent = writer
        .call(|s| {
            let parent = add(s, "root", b"null", &[]);
            let child = add(s, "leaf", b"true", &[&parent]);
            s.delete_task(admin("remove-leaf"), &child, None)?;
            Ok(parent)
        })
        .await
        .unwrap();
    let first = updates(&app, &idle["cursor"]).await;
    assert_eq!(first["tasks"][1]["status"], "DELETED");
    assert_eq!(first["tasks"][1]["depends_on"], json!([parent]));
    writer
        .call(move |s| s.delete_task(admin("remove-root"), &parent, None))
        .await
        .unwrap();
    let last = updates(&app, &first["cursor"]).await;
    assert!(last["project_complete"].as_bool().unwrap());
    assert_eq!(
        last["tasks"],
        status(&app, "member").await["result"]["tasks"]
    );
    assert_eq!(last["tasks"][1]["depends_on"], json!([]));
    thread.shutdown().await.unwrap();
}
