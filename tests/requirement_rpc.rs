mod common;
#[path = "common/service.rs"]
mod support;

use common::*;
use support::*;
use swarmit::{
    rpc::*,
    service::rejection,
    store::{self, PlanFailure, Store},
};
use tonic::{Code, Request, Status};

fn submit(goal: &str, key: &str) -> SubmitRequirementRequest {
    SubmitRequirementRequest {
        project_id: "survey".into(),
        request_id: key.into(),
        goal: goal.into(),
    }
}

fn read(id: Option<&str>) -> GetProjectStatusRequest {
    GetProjectStatusRequest {
        project_id: "survey".into(),
        request_id: "view".into(),
        requirement_id: id.map(String::from),
    }
}

fn detail(status: Status) -> String {
    let response = status.into_http::<()>();
    let from_headers = Status::from_header_map(response.headers()).unwrap();
    let refusal = rejection(&from_headers).expect("business refusal survives gRPC trailers");
    let expected = match refusal.code.as_str() {
        "BLANK_GOAL" => Code::InvalidArgument,
        "REQUEST_CONFLICT" => Code::AlreadyExists,
        "STALE_REQUIREMENT" | "STALE_FAILURE" => Code::FailedPrecondition,
        "MISSING_REQUIREMENT" => Code::NotFound,
        other => panic!("unexpected business rejection {other}"),
    };
    assert_eq!(from_headers.code(), expected);
    refusal.code
}

#[tokio::test]
async fn metadata_selects_current_identity_and_prevents_cross_project_and_slave_access() {
    let (server, _, _, owner) = setup(|| Store::open(":memory:")).await;
    let missing = server
        .get_project_status(Request::new(read(None)))
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Code::Unauthenticated);
    assert!(rejection(&missing).is_none());
    let mut duplicate = request("owner", read(None));
    duplicate
        .metadata_mut()
        .append("authorization", "Bearer test-member".parse().unwrap());
    assert_eq!(
        server
            .get_project_status(duplicate)
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    for project in ["library", "absent"] {
        let mut call = read(None);
        call.project_id = project.into();
        let status = server
            .get_project_status(request("member", call))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::PermissionDenied);
        assert!(rejection(&status).is_none());
    }
    assert_eq!(
        server
            .submit_requirement(request("worker", submit("goal", "req")))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        server
            .submit_requirement(request("member", submit("goal", "")))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    owner.shutdown().await.unwrap();
    let unavailable = server
        .get_project_status(request("owner", read(None)))
        .await
        .unwrap_err();
    assert_eq!(unavailable.code(), Code::Unavailable);
    assert!(rejection(&unavailable).is_none());
    assert!(!unavailable.message().contains("writer"));
}

#[tokio::test]
async fn receipts_replay_both_acceptance_and_refusals_while_status_remains_live() {
    let (server, _, writer, owner) = setup(|| Store::open(":memory:")).await;
    assert_eq!(
        detail(
            server
                .submit_requirement(request("member", submit("  ", "bad")))
                .await
                .unwrap_err()
        ),
        "BLANK_GOAL"
    );
    assert_eq!(
        detail(
            server
                .submit_requirement(request("member", submit("goal", "bad")))
                .await
                .unwrap_err()
        ),
        "REQUEST_CONFLICT"
    );
    let missing = ReviseRequirementRequest {
        project_id: "survey".into(),
        request_id: "unknown".into(),
        requirement_id: "unknown".into(),
        expected_requirement_version: 1,
        goal: "text".into(),
    };
    assert_eq!(
        detail(
            server
                .revise_requirement(request("member", missing))
                .await
                .unwrap_err()
        ),
        "MISSING_REQUIREMENT"
    );
    let saved = server
        .submit_requirement(request("member", submit("goal", "good")))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(saved.requirement_version, 1);
    assert_eq!(saved.state(), PlanningState::PendingPlan);
    let first = server
        .get_project_status(request("owner", read(None)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.requirements.len(), 1);
    assert_eq!(first.requirements[0].submitter, "member");
    assert!(first.requirements[0].history.is_empty());
    assert!(!first.project_complete);
    writer
        .call(|s| {
            let job = s.start_planning("survey")?.unwrap();
            s.adopt_plan(&job, &store::Plan::default())?;
            Ok(())
        })
        .await
        .unwrap();
    let replay = server
        .submit_requirement(request("member", submit("goal", "good")))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay, saved);
    let fresh = server
        .get_project_status(request("owner", read(None)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fresh.graph_version, first.graph_version);
    assert_eq!(
        fresh.requirements[0].current.as_ref().unwrap().state(),
        PlanningState::Planned
    );
    assert!(fresh.project_complete);
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn only_the_author_or_administrator_can_edit_and_exactly_one_revision_wins() {
    let (server, _, _, owner) = setup(|| Store::open(":memory:")).await;
    let id = server
        .submit_requirement(request("member", submit("original", "submit")))
        .await
        .unwrap()
        .into_inner()
        .requirement_id;
    let revise = |goal: &str| ReviseRequirementRequest {
        project_id: "survey".into(),
        request_id: "edit".into(),
        requirement_id: id.clone(),
        expected_requirement_version: 1,
        goal: goal.into(),
    };
    let rejected = server
        .revise_requirement(request("other", revise("unauthorized")))
        .await
        .unwrap_err();
    assert_eq!(rejected.code(), Code::PermissionDenied);
    let (a, b) = tokio::join!(
        server.revise_requirement(request("member", revise("member"))),
        server.revise_requirement(request("owner", revise("owner"))),
    );
    let (winner, loser) = match (a, b) {
        (Ok(won), Err(lost)) | (Err(lost), Ok(won)) => (won.into_inner(), lost),
        _ => panic!("exactly one edit commits"),
    };
    assert_eq!(winner.requirement_version, 2);
    assert_eq!(detail(loser), "STALE_REQUIREMENT");
    let view = server
        .get_project_status(request("member", read(Some(&id))))
        .await
        .unwrap()
        .into_inner();
    let record = &view.requirements[0];
    assert_eq!(record.history.len(), 2);
    assert_eq!(record.history[0].goal, "original");
    let current = record.current.as_ref().unwrap();
    assert_eq!(current.version, 2);
    assert_eq!(current.author, current.goal);
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn planning_errors_and_retries_follow_the_reviewed_version_and_current_permissions() {
    let clock = Clock::default();
    let startup = clock.clone();
    let (server, auth, writer, owner) = setup(move || Ok(startup.open(":memory:"))).await;
    let id = server
        .submit_requirement(request("member", submit("start", "submit")))
        .await
        .unwrap()
        .into_inner()
        .requirement_id;
    for attempt in 0..3 {
        clock.set(attempt * 3000);
        writer
            .call(|s| {
                let job = s.start_planning("survey")?.unwrap();
                s.planning_failed(&job, PlanFailure::Execution("private diagnostic".into()))
            })
            .await
            .unwrap();
    }
    let view = server
        .get_project_status(request("owner", read(Some(&id))))
        .await
        .unwrap()
        .into_inner();
    assert!(
        matches!(&view.pending_decisions[0].kind,Some(decision::Kind::Planning(p)) if p.requirement_id==id && p.version==1)
    );
    let record = view.requirements[0].current.as_ref().unwrap();
    assert_eq!(record.last_error.as_deref(), Some("private diagnostic"));
    let failure = record.failure_id.clone().unwrap();
    let retry = |key: &str, failure_id: &str| RetryPlanningRequest {
        project_id: "survey".into(),
        request_id: key.into(),
        requirement_id: id.clone(),
        expected_requirement_version: 1,
        failure_id: failure_id.into(),
    };
    auth.replace(&config("member")).unwrap();
    let member = server
        .get_project_status(request("owner", read(Some(&id))))
        .await
        .unwrap()
        .into_inner();
    let record = &member.requirements[0];
    for version in record.history.iter().chain(&record.current) {
        assert!(version.last_error.is_none() && version.failure_id.is_none());
    }
    assert_eq!(
        server
            .retry_planning(request("owner", retry("retry", &failure)))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    auth.replace(&config("admin")).unwrap();
    assert_eq!(
        detail(
            server
                .retry_planning(request("owner", retry("obsolete", "old")))
                .await
                .unwrap_err()
        ),
        "STALE_FAILURE"
    );
    let saved = server
        .retry_planning(request("owner", retry("retry", &failure)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(saved.state(), PlanningState::PendingPlan);
    assert_eq!(
        server
            .retry_planning(request("owner", retry("retry", &failure)))
            .await
            .unwrap()
            .into_inner(),
        saved
    );
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn status_preserves_plan_links_split_history_waiting_inputs_and_visible_blockers() {
    use store::{ConflictReport, MaintenanceProposal, NewTask, Outcome, Plan, ProposedTask};
    let (server, _, writer, owner) = setup(|| Store::open(":memory:")).await;
    let (id, other, parent, child, waiter) = writer
        .call(|s| {
            let task = |id: &str| ProposedTask {
                id: id.into(),
                task: NewTask {
                    payload: b"null".to_vec(),
                    depends_on: vec![],
                    scope: vec![],
                },
            };
            let first = s.submit_requirement(admin("one"), "first")?.requirement_id;
            let job = s.start_planning("survey")?.unwrap();
            s.adopt_plan(
                &job,
                &Plan {
                    tasks: vec![task("parent")],
                    ..Default::default()
                },
            )?;
            let other = s.submit_requirement(admin("two"), "second")?.requirement_id;
            let job = s.start_planning("survey")?.unwrap();
            s.adopt_plan(&job, &Plan::default())?;
            let original = claim(s, "worker", "first");
            let parent = original.binding.task_id.clone();
            let waiter = add(s, "next", b"true", &[&parent]);
            let receipt = s.deliver_task(
                slave("worker", "split"),
                &original.binding,
                &Outcome::Split {
                    tasks: vec![task("child")],
                },
            )?;
            let child = receipt.replacements["child"].clone();
            let split = claim(s, "worker", "second");
            s.deliver_task(
                slave("worker", "help"),
                &split.binding,
                &Outcome::Failure {
                    reason: "private reason".into(),
                    help_request: Some("private question".into()),
                },
            )?;
            let review = s.start_maintenance("survey")?.unwrap();
            s.finish_maintenance(
                &review,
                Some(&MaintenanceProposal {
                    conflicts: vec![ConflictReport {
                        requirement_ids: vec![first.clone(), other.clone()],
                        question: "Which goal?".into(),
                    }],
                    ..Default::default()
                }),
            )?;
            Ok((first, other, parent, child, waiter))
        })
        .await
        .unwrap();
    let status = server
        .get_project_status(request("member", read(Some(&id))))
        .await
        .unwrap()
        .into_inner();
    assert!(!status.project_complete);
    let first = status
        .requirements
        .iter()
        .find(|r| r.requirement_id == id)
        .unwrap();
    let current = first.current.as_ref().unwrap();
    assert_eq!(current.task_ids, [parent.as_str()]);
    assert_eq!(current.active_task_ids, [child.as_str()]);
    let task = |key: &str| status.tasks.iter().find(|t| t.task_id == key).unwrap();
    assert_eq!(task(&parent).status(), TaskState::Replaced);
    assert_eq!(task(&parent).replacements["child"], child);
    assert_eq!(task(&waiter).unfinished, [child.as_str()]);
    assert!(task(&child).needs_answer);
    assert!(status.pending_decisions.iter().any(
        |d| matches!(&d.kind,Some(decision::Kind::Task(t)) if t.task_id==child && t.needs_answer)
    ));
    assert!(status.pending_decisions.iter().any(|d|matches!(&d.kind,Some(decision::Kind::Conflict(c)) if c.question=="Which goal?" && c.versions[&id]==1 && c.versions[&other]==1)));
    assert!(!format!("{status:?}").contains("private "));
    owner.shutdown().await.unwrap();
}

#[test]
fn large_deletion_refusals_fit_the_body_and_keep_the_status_trailers_bounded() {
    use swarmit::access::AccessError;
    let ids: Vec<_> = (0..10000).map(|i| format!("task-{i}")).collect();
    let reason = || store::Rejection::HasDependents(ids.clone());
    let body = Rejection::from(reason());
    assert_eq!(body.related_task_ids, ids);
    let status = Status::from(AccessError::Rejected(reason()));
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(rejection(&status).unwrap().code, "HAS_DEPENDENTS");
    let response = status.into_http::<()>();
    let total: usize = response
        .headers()
        .iter()
        .map(|(name, value)| name.as_str().len() + value.len())
        .sum();
    assert!(total < 1024);
}
