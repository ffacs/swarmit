#[path = "common/cli.rs"]
mod cli;
mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/service.rs"]
mod support;
#[path = "common/web.rs"]
mod web;

use common::*;
use serde_json::json;
use swarmit::store::*;

fn member() -> Call<'static> {
    Call {
        role: Role::Member,
        caller: "member",
        ..admin("metrics")
    }
}

#[test]
fn dispatch_latency_excludes_dependencies_and_tracks_each_retry_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let clock = Clock::default();
    let mut s = clock.open(&path);
    let empty = s.project_metrics(member()).unwrap();
    assert_eq!(empty.attempts, 0);
    assert_eq!(empty.failure_rate, None);
    assert_eq!(empty.retry_rate, None);
    assert_eq!(empty.mean_queue_ms, None);
    assert!(matches!(
        s.project_metrics(slave("worker", "read")),
        Err(Error::Forbidden)
    ));
    let a = add(&mut s, "a", b"true", &[]);
    let b = add(&mut s, "b", b"true", &[]);
    let join = add(&mut s, "join", b"null", &[&a, &b]);
    clock.set(10);
    let first = claim(&mut s, "one", "a");
    let running = s.project_metrics(member()).unwrap();
    assert_eq!(running.mean_queue_ms, Some(10.0));
    assert_eq!(running.mean_execution_ms, None);
    clock.set(20);
    let second = claim(&mut s, "two", "b");
    clock.set(30);
    success(&mut s, "two", "ok", &second, b"42");
    clock.set(40);
    success(&mut s, "one", "ok", &first, b"42");
    drop(s);
    clock.set(50);
    let mut s = clock.open(&path);
    clock.set(60);
    let task = claim(&mut s, "one", "join");
    assert_eq!(task.binding.task_id, join);
    clock.set(90);
    s.deliver_task(
        slave("one", "fail"),
        &task.binding,
        &Outcome::Failure {
            reason: "try again".into(),
            help_request: None,
        },
    )
    .unwrap();
    clock.set(100);
    claim(&mut s, "two", "retry");
    clock.set(210);
    let expired = s.project_metrics(member()).unwrap();
    assert_eq!(expired.expired_attempts, 1);
    assert_eq!(expired.failed_attempts, 2);
    assert_eq!(expired.finished_attempts, 4);
    assert_eq!(expired.failure_rate, Some(0.5));
    clock.set(230);
    let last = claim(&mut s, "three", "retry");
    claim(&mut s, "three", "retry");
    clock.set(250);
    success(&mut s, "three", "finish", &last, b"null");
    let final_stats = s.project_metrics(member()).unwrap();
    assert_eq!(final_stats.queue_samples, 5);
    assert_eq!(final_stats.mean_queue_ms, Some(16.0));
    assert_eq!(final_stats.execution_samples, 5);
    assert_eq!(final_stats.mean_execution_ms, Some(38.0));
    assert_eq!(final_stats.failure_rate, Some(0.4));
    assert_eq!(final_stats.retry_rate, Some(0.4));
}

#[test]
fn maintenance_reblocking_restarts_only_the_newly_ready_interval() {
    let clock = Clock::default();
    let mut s = clock.open(":memory:");
    let task = add(&mut s, "old", b"null", &[]);
    let dep = add(&mut s, "gate", b"true", &[]);
    for (at, op) in [
        (
            10,
            Operation::AddEdge {
                task_id: task.clone(),
                depends_on: dep.clone(),
            },
        ),
        (
            30,
            Operation::RemoveEdge {
                task_id: task.clone(),
                depends_on: dep.clone(),
            },
        ),
    ] {
        clock.set(at);
        let job = s.start_maintenance("survey").unwrap().unwrap();
        let proposal = MaintenanceProposal {
            operations: vec![op],
            ..Default::default()
        };
        assert!(matches!(
            s.finish_maintenance(&job, Some(&proposal)).unwrap(),
            MaintenanceResult::Applied { .. }
        ));
    }
    clock.set(37);
    assert_eq!(claim(&mut s, "one", "old").binding.task_id, task);
    assert_eq!(
        s.project_metrics(member()).unwrap().mean_queue_ms,
        Some(7.0)
    );
    assert_eq!(claim(&mut s, "two", "gate").binding.task_id, dep);
    assert_eq!(
        s.project_metrics(member()).unwrap().mean_queue_ms,
        Some(22.0)
    );
}

#[test]
fn legacy_timing_gaps_remain_unknown_without_losing_outcomes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy");
    let clock = Clock::default();
    let mut s = clock.open(&path);
    add(&mut s, "old", b"true", &[]);
    let work = claim(&mut s, "one", "start");
    success(&mut s, "one", "end", &work, b"true");
    drop(s);
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TABLE queue_entries; DELETE FROM attempt_details;")
        .unwrap();
    let mut s = clock.open(path);
    let observed = s.project_metrics(member()).unwrap();
    assert_eq!(observed.finished_attempts, 1);
    assert_eq!(observed.failure_rate, Some(0.0));
    assert_eq!(observed.queue_samples, 0);
    assert_eq!(observed.mean_execution_ms, None);
    assert_eq!(observed.mean_queue_ms, None);
}

#[tokio::test]
async fn cli_and_web_offer_member_aggregates_without_task_or_holder_details() {
    let (server, auth, writer, thread) = support::setup(|| {
        let time = Clock::default();
        let mut s = time.open(":memory:");
        add(&mut s, "work", b"true", &[]);
        time.set(16);
        let task = claim(&mut s, "executor", "run");
        time.set(34);
        success(&mut s, "executor", "ok", &task, b"true");
        Ok(s)
    })
    .await;
    let app = web::api(&auth, &writer);
    let op = json!({"method":"GetProjectMetrics"});
    web::call(&app, "worker", "x", op.clone(), 403).await;
    let web = web::call(&app, "member", "x", op, 200).await;
    assert_eq!(web["result"]["queue_samples"], "1");
    assert_eq!(web["result"]["mean_queue_ms"], 16.0);
    assert!(!web.to_string().contains("executor"));
    let live = grpc::Running::start(server).await;
    let dir = tempfile::tempdir().unwrap();
    let client = || cli::client(dir.path(), &live.endpoint, "member");
    let args = ["status", "--metrics"];
    let report = cli::json(client().args(args)).await;
    assert_eq!(report["attempts"], 1);
    assert_eq!(report["mean_execution_ms"], 18.0);
    assert_eq!(report["failure_rate"], 0.0);
    assert!(!report.to_string().contains("task_id"));
    assert!(cli::success(client().args(args)).await.contains("16.0 ms"));
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[test]
fn batch_and_split_entries_start_waiting_only_when_dispatchable() {
    let clock = Clock::default();
    let mut s = clock.open(":memory:");
    let node = |id: &str, deps: Vec<&str>| BatchTask {
        id: id.into(),
        name: None,
        task: NewTask {
            payload: b"true".to_vec(),
            depends_on: deps.into_iter().map(String::from).collect(),
            scope: vec![],
        },
        options: Default::default(),
    };
    let created = s
        .add_tasks(
            admin("create"),
            &[node("end", vec!["root"]), node("root", vec![])],
        )
        .unwrap();
    clock.set(5);
    let root = claim(&mut s, "worker", "take");
    clock.set(10);
    let tasks = [node("second", vec!["first"]), node("first", vec![])]
        .into_iter()
        .map(|n| ProposedTask {
            id: n.id,
            name: n.name,
            task: n.task,
            options: Default::default(),
        })
        .collect();
    s.deliver_task(
        slave("worker", "split"),
        &root.binding,
        &Outcome::Split { tasks },
    )
    .unwrap();
    clock.set(13);
    let first = claim(&mut s, "worker", "first");
    clock.set(18);
    success(&mut s, "worker", "first-ok", &first, b"true");
    clock.set(20);
    let second = claim(&mut s, "worker", "second");
    clock.set(30);
    success(&mut s, "worker", "second-ok", &second, b"true");
    clock.set(32);
    let end = claim(&mut s, "worker", "end");
    assert_eq!(end.binding.task_id, created.mapping["end"]);
    let m = s.project_metrics(member()).unwrap();
    assert_eq!(m.queue_samples, 4);
    assert_eq!(m.mean_queue_ms, Some(3.0));
    assert_eq!(m.finished_attempts, 3);
    assert_eq!(m.failure_rate, Some(0.0));
}
