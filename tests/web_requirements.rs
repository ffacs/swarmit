mod common;
#[path = "common/service.rs"]
mod support;
#[path = "common/web.rs"]
mod web;

use common::*;
use serde_json::{Value, json};
use swarmit::{
    rpc,
    store::{PlanFailure, Store},
    writer::Writer,
};
use tower::ServiceExt;
use web::*;

fn submit(goal: &str) -> Value {
    json!({"method":"SubmitRequirement","goal":goal})
}

fn edit(id: &str, goal: &str, version: impl Into<Value>) -> Value {
    json!({"method":"ReviseRequirement","requirement_id":id,
        "goal":goal,"expected_requirement_version":version.into()})
}

#[tokio::test]
async fn lost_reply_and_cross_transport_replay_have_only_one_planning_job() {
    let (grpc, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let goal = "  调查问卷\nCount once per step  ";
    let op = submit(goal);
    call(&app, "worker", "new", op.clone(), 403).await;
    assert_eq!(
        call(&app, "member", "blank", submit(" \n"), 422).await,
        json!({"code":"BLANK_GOAL"})
    );
    assert_eq!(
        call(&app, "member", "blank", op.clone(), 409).await,
        json!({"code":"REQUEST_CONFLICT"})
    );
    let dropped = app
        .clone()
        .oneshot(request("member", "new", op.clone()))
        .await
        .unwrap();
    assert_eq!(dropped.status(), 200);
    drop(dropped);
    let receipt = grpc
        .submit_requirement(support::request(
            "member",
            rpc::SubmitRequirementRequest {
                project_id: "survey".into(),
                request_id: "new".into(),
                goal: goal.into(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let id = receipt.requirement_id;
    assert_eq!(receipt.requirement_version, 1);
    let expected = json!({"requirement_id":id,"requirement_version":"1","state":"PENDING_PLAN"});
    writer
        .call(move |s| {
            let job = s.start_planning("survey")?.unwrap();
            assert_eq!(job.input().requirement_id, id);
            assert_eq!(job.input().goal, goal);
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(
        call(&app, "member", "new", op, 200).await["result"],
        expected
    );
    assert_eq!(
        call(&app, "member", "new", submit("edited"), 409).await["code"],
        "REQUEST_CONFLICT"
    );
    writer
        .call(|s| {
            assert!(s.start_planning("survey")?.is_none());
            Ok(())
        })
        .await
        .unwrap();
    let view = status(&app, "member").await;
    let rows = view["result"]["requirements"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["current"]["state"], "PLANNING");
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn two_editors_cannot_overwrite_one_another_or_replay_after_losing_access() {
    let (grpc, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let saved = call(&app, "member", "new", submit("First"), 200).await;
    let id = saved["result"]["requirement_id"].as_str().unwrap();
    call(&app, "other", "edit", edit(id, "Not mine", 1), 403).await;
    assert_eq!(
        call(&app, "member", "blank", edit(id, " ", "1"), 422).await["code"],
        "BLANK_GOAL"
    );
    assert_eq!(
        call(&app, "member", "missing", edit("gone", "New", "1"), 404).await["code"],
        "MISSING_REQUIREMENT"
    );
    let member = edit(id, "Member", "1");
    let owner = edit(id, "Admin", 1);
    let (a, b) = tokio::join!(
        app.clone()
            .oneshot(request("member", "edit", member.clone())),
        app.clone().oneshot(request("owner", "edit", owner.clone())),
    );
    let codes = [a.unwrap().status().as_u16(), b.unwrap().status().as_u16()];
    assert!(matches!(codes, [200, 409] | [409, 200]));
    let mut winner = None;
    for (code, who, op) in [(codes[0], "member", member), (codes[1], "owner", owner)] {
        let response = call(&app, who, "edit", op.clone(), code).await;
        if code == 200 {
            assert_eq!(response["result"]["requirement_version"], "2");
            winner = Some((who, op["goal"].clone()));
        } else {
            assert_eq!(response, json!({"code":"STALE_REQUIREMENT"}));
        }
    }
    let history = call(
        &app,
        "member",
        "history",
        json!({"method":"GetProjectStatus","requirement_id":id}),
        200,
    )
    .await;
    let revisions = history["result"]["requirements"][0]["history"]
        .as_array()
        .unwrap();
    assert_eq!(revisions.len(), 2);
    let (author, goal) = winner.unwrap();
    assert_eq!(revisions[1]["goal"], goal);
    assert_eq!(revisions[1]["author"], author);
    let last = edit(id, "Final", "2");
    let receipt = grpc
        .revise_requirement(support::request(
            "owner",
            rpc::ReviseRequirementRequest {
                project_id: "survey".into(),
                request_id: "last".into(),
                requirement_id: id.into(),
                expected_requirement_version: 2,
                goal: "Final".into(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(receipt.requirement_version, 3);
    let accepted = call(&app, "owner", "last", last.clone(), 200).await;
    assert_eq!(accepted["result"]["requirement_version"], "3");
    assert_eq!(
        call(&app, "owner", "last", edit(id, "Final", 2), 200).await,
        accepted
    );
    auth.replace(&support::config("member")).unwrap();
    call(&app, "owner", "last", last, 403).await;
    call(&app, "owner", "more", edit(id, "Draft", 3), 403).await;
    thread.shutdown().await.unwrap();
}

async fn fail(writer: &Writer, clock: &Clock, start: i64) {
    let clock = clock.clone();
    writer
        .call(move |s| {
            for delay in [0, 1000, 3000] {
                clock.set(start + delay);
                let job = s.start_planning("survey")?.unwrap();
                s.planning_failed(&job, PlanFailure::Execution("diagnostic".into()))?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn planning_retry_must_match_the_open_failure_even_on_the_same_version() {
    let clock = Clock::default();
    let initial = clock.clone();
    let (grpc, auth, writer, thread) = support::setup(move || Ok(initial.open(":memory:"))).await;
    let app = api(&auth, &writer);
    let saved = call(&app, "member", "new", submit("First"), 200).await;
    let id = &saved["result"]["requirement_id"];
    fail(&writer, &clock, 0).await;
    let snapshot = status(&app, "owner").await;
    let failed = &snapshot["result"]["requirements"][0]["current"];
    let op = json!({"method":"RetryPlanning","requirement_id":id,
        "expected_requirement_version":failed["version"],"failure_id":failed["failure_id"]});
    call(&app, "member", "retry", op.clone(), 403).await;
    let mut wrong_version = op.clone();
    wrong_version["expected_requirement_version"] = json!("2");
    assert_eq!(
        call(&app, "owner", "version", wrong_version, 409).await["code"],
        "STALE_FAILURE"
    );
    let mut missing = op.clone();
    missing["requirement_id"] = json!("gone");
    assert_eq!(
        call(&app, "owner", "missing", missing, 404).await["code"],
        "MISSING_REQUIREMENT"
    );
    let retry = call(&app, "owner", "retry", op.clone(), 200).await;
    assert_eq!(retry["result"], saved["result"]);
    fail(&writer, &clock, 3000).await;
    let newer = status(&app, "owner").await;
    let again = &newer["result"]["requirements"][0]["current"];
    assert_eq!(again["state"], "PLAN_FAILED");
    assert_ne!(again["failure_id"], failed["failure_id"]);
    assert_eq!(
        call(&app, "owner", "old", op.clone(), 409).await,
        json!({"code":"STALE_FAILURE"})
    );
    assert_eq!(call(&app, "owner", "retry", op.clone(), 200).await, retry);
    let mut changed = op.clone();
    changed["failure_id"] = again["failure_id"].clone();
    assert_eq!(
        call(&app, "owner", "retry", changed, 409).await["code"],
        "REQUEST_CONFLICT"
    );
    let receipt = grpc
        .retry_planning(support::request(
            "owner",
            rpc::RetryPlanningRequest {
                project_id: "survey".into(),
                request_id: "retry".into(),
                requirement_id: id.as_str().unwrap().into(),
                expected_requirement_version: 1,
                failure_id: failed["failure_id"].as_str().unwrap().into(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(receipt.state(), rpc::PlanningState::PendingPlan);
    assert_eq!(receipt.requirement_version, 1);
    assert_eq!(status(&app, "owner").await, newer);
    auth.replace(&support::config("member")).unwrap();
    call(&app, "owner", "retry", op, 403).await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn version_checks_never_round_or_coerce_the_reviewed_number() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let saved = call(&app, "member", "new", submit("First"), 200).await;
    let id = saved["result"]["requirement_id"].as_str().unwrap();
    for input in [
        json!(null),
        json!(true),
        json!(1.0),
        json!(1.2),
        json!(-1),
        json!("01"),
        json!(" 1"),
        json!("+1"),
        json!("1e0"),
        json!(1_u64 << 53),
        json!("18446744073709551616"),
    ] {
        call(&app, "member", "edit", edit(id, "Draft", input), 400).await;
    }
    for (i, input) in [
        json!((1_u64 << 53) - 1),
        json!("9007199254740993"),
        json!(u64::MAX.to_string()),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            call(
                &app,
                "member",
                &format!("large-{i}"),
                edit(id, "Draft", input),
                409
            )
            .await["code"],
            "STALE_REQUIREMENT"
        );
    }
    call(&app, "member", "edit", edit(id, "Draft", "1"), 200).await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn minimum_response_capacity_always_fits_a_committed_receipt() {
    use swarmit::{access::Gateway, service::ResponseLimit};
    let clock = Clock::default();
    let initial = clock.clone();
    let (_, auth, writer, thread) = support::setup(move || Ok(initial.open(":memory:"))).await;
    let mut access: Value = serde_json::from_slice(&support::config("admin")).unwrap();
    let long_id = "\n".repeat(1024) + "user";
    access["principals"][0]["id"] = json!(long_id);
    auth.replace(&serde_json::to_vec(&access).unwrap()).unwrap();
    let app = swarmit::web::router(
        Gateway::new(writer.clone(), auth.clone()),
        ResponseLimit::new(1024).unwrap(),
    );
    let receipt = call(&app, "owner", "long", submit("First"), 200).await;
    assert_eq!(receipt["role"], "admin");
    assert!(receipt.get("caller_id").is_none());
    assert_eq!(
        call(&app, "owner", "long", submit("First"), 200).await,
        receipt
    );
    let id = receipt["result"]["requirement_id"].as_str().unwrap();
    call(&app, "owner", "edit", edit(id, "Second", "1"), 200).await;
    fail(&writer, &clock, 0).await;
    let view = status(&api(&auth, &writer), "owner").await;
    assert_eq!(view["caller_id"], long_id);
    let current = &view["result"]["requirements"][0]["current"];
    assert_eq!(current["version"], "2");
    let op = json!({"method":"RetryPlanning","requirement_id":id,
        "expected_requirement_version":"2","failure_id":current["failure_id"]});
    let retry = call(&app, "owner", "retry", op.clone(), 200).await;
    assert_eq!(call(&app, "owner", "retry", op, 200).await, retry);
    thread.shutdown().await.unwrap();
}
