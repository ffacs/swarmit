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
async fn large_project_idle_and_single_change_polls_fit_in_one_kib() {
    use swarmit::{access::Gateway, service::ResponseLimit};
    let (_, auth, writer, thread) = support::setup(|| {
        let mut s = Clock::default().open(":memory:");
        let tasks: Vec<_> = (0..10_000)
            .map(|id| BatchTask {
                id: id.to_string(),
                name: None,
                task: NewTask {
                    depends_on: vec![],
                    payload: b"null".to_vec(),
                    scope: vec![],
                },
                options: Default::default(),
            })
            .collect();
        s.add_tasks(admin("seed"), &tasks)?;
        Ok(s)
    })
    .await;
    let baseline = updates(&api(&auth, &writer), &Value::Null).await;
    assert_eq!(baseline["tasks"].as_array().unwrap().len(), 10_000);
    let small = swarmit::web::router(
        Gateway::new(writer.clone(), auth),
        ResponseLimit::new(1024).unwrap(),
    );
    let idle = updates(&small, &baseline["cursor"]).await;
    assert_eq!(idle["tasks"], json!([]));
    let id = writer
        .call(|s| Ok(claim(s, "worker", "start").binding.task_id))
        .await
        .unwrap();
    let change = updates(&small, &idle["cursor"]).await;
    assert_eq!(change["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(change["tasks"][0]["task_id"], id);
    assert_eq!(change["tasks"][0]["status"], "RUNNING");
    thread.shutdown().await.unwrap();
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
                options: Default::default(),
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

#[tokio::test]
async fn current_baselines_omit_history_and_search_pages_older_tasks_by_literal_name_or_id() {
    let (_, auth, writer, thread) = support::setup(|| {
        let mut s = Store::open(":memory:")?;
        for i in 0..52 {
            let task = s.add_named_task(
                admin(&i.to_string()),
                &NewTask {
                    depends_on: vec![],
                    payload: br#""hidden""#.to_vec(),
                    scope: vec![],
                },
                Some(&format!("Report {i}%")),
            )?;
            s.delete_task(admin(&i.to_string()), &task.task_id, None)?;
        }
        add(&mut s, "live", b"true", &[]);
        Ok(s)
    })
    .await;
    let app = api(&auth, &writer);
    let op = json!({"method":"GetProjectStatus","updates":true,"current_only":true});
    let first = call(&app, "member", "read", op, 200).await;
    let current = &first["result"];
    assert_eq!(current["tasks"].as_array().unwrap().len(), 1);
    let all = updates(&app, &current["cursor"]).await;
    assert_eq!(all["delta"], false);
    assert_eq!(all["tasks"].as_array().unwrap().len(), 53);
    let page = |page, query: &str| {
        call(
            &app,
            "member",
            "read",
            json!({"method":"GetProjectHistory","query":query,"page":page}),
            200,
        )
    };
    let latest = page(0, "").await;
    assert_eq!(latest["result"]["tasks"][0]["name"], "Report 51%");
    assert_eq!(latest["result"]["total"], "52");
    assert_eq!(latest["result"]["tasks"].as_array().unwrap().len(), 50);
    assert!(!latest.to_string().contains("hidden"));
    let older = page(1, "").await;
    assert_eq!(older["result"]["tasks"].as_array().unwrap().len(), 2);
    let last = &older["result"]["tasks"][1];
    assert_eq!(last["name"], "Report 0%");
    assert_eq!(page(0, "REPORT 0%").await["result"]["tasks"], json!([last]));
    let id = last["task_id"].as_str().unwrap();
    assert_eq!(page(0, id).await["result"]["tasks"], json!([last]));
    assert_eq!(page(0, "_").await["result"]["total"], "0");
    assert_eq!(page(2, "").await["result"]["tasks"], json!([]));
    let small = swarmit::web::router(
        swarmit::access::Gateway::new(writer.clone(), auth),
        swarmit::service::ResponseLimit::new(1024).unwrap(),
    );
    for index in 0..52 {
        let item = call(
            &small,
            "member",
            "read",
            json!({"method":"GetProjectHistory","page":index}),
            200,
        )
        .await;
        let result = &item["result"];
        assert_eq!(result["total"], "52");
        assert_eq!(result["page_size"], 1);
        assert_eq!(result["tasks"].as_array().unwrap().len(), 1);
        assert_eq!(
            result["tasks"][0]["name"],
            format!("Report {}%", 51 - index)
        );
    }
    thread.shutdown().await.unwrap();
}
