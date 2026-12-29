mod common;
#[path = "common/agent.rs"]
mod mock;

use common::*;
use mock::*;
use std::time::Duration;
use swarmit::{
    agent::{AgentResult, AgentRole},
    runtime::start_planner,
    store::*,
    writer::{Writer, WriterThread},
};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

async fn database() -> (Writer, WriterThread) {
    Writer::start(|| Store::open(":memory:")).await.unwrap()
}

async fn removed(path: &std::path::Path) {
    timeout(Duration::from_secs(2), async {
        while path.exists() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("temporary directory was removed");
}

async fn submit(writer: &Writer, key: &'static str) -> AcceptedRequirement {
    writer
        .call(move |store| store.submit_requirement(admin(key), key))
        .await
        .unwrap()
}

async fn wait_state(writer: &Writer, id: &str, state: PlanningState) -> Revision {
    timeout(Duration::from_secs(6), async {
        loop {
            let status = writer
                .call(|store| store.project_status(admin("read"), None))
                .await
                .unwrap();
            if let Some(saved) = status
                .requirements
                .into_iter()
                .find(|r| r.requirement_id == id && r.current.state == state)
            {
                return saved.current;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expected planning transition")
}

fn plan() -> AgentResult {
    AgentResult::parse(
        AgentRole::Planner,
        br#"{"tasks":[{"id":"a","payload":true,"depends_on":[]}]}"#,
    )
    .unwrap()
}

#[tokio::test]
async fn startup_and_new_commits_plan_while_the_writer_keeps_serving_and_replays_do_not_duplicate()
{
    let (writer, owner) = database().await;
    let on_disk = submit(&writer, "first").await;
    let stop = CancellationToken::new();
    let (planner, mut calls) = agent();
    let run = start_planner(writer.clone(), "survey".into(), planner, stop.clone());
    let first = calls.next().await;
    assert_eq!(first.request.role, AgentRole::Planner);
    assert!(first.path.is_dir());
    assert!(first.request.context.contains("first"));
    assert!(matches!(
        writer
            .call(|s| s.claim_task(slave("slave", "wait")))
            .await
            .unwrap(),
        Claim::Wait { .. }
    ));
    assert_eq!(submit(&writer, "first").await, on_disk);
    let next = submit(&writer, "second").await;
    let second = calls.next().await;
    assert!(second.request.context.contains("second"));
    let path = second.path.clone();
    assert_ne!(first.path, path);
    second.send(plan());
    wait_state(&writer, &next.requirement_id, PlanningState::Planned).await;
    assert!(!path.exists());
    let assignment = writer
        .call(|s| Ok(claim(s, "slave", "claim")))
        .await
        .unwrap();
    assert_eq!(assignment.payload, b"true");
    assert!(!first.cancel.is_cancelled());
    first.send(AgentResult::Planner(Plan::default()));
    wait_state(&writer, &on_disk.requirement_id, PlanningState::Planned).await;
    assert!(calls.none());
    stop.cancel();
    run.await.unwrap().unwrap();
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn supersession_cancels_only_the_obsolete_job_and_new_goals_reuse_the_previous_text() {
    let (writer, owner) = database().await;
    let stop = CancellationToken::new();
    let (planner, mut calls) = agent();
    let run = start_planner(writer.clone(), "survey".into(), planner, stop.clone());
    let id = submit(&writer, "old goal").await.requirement_id;
    let old = calls.next().await;
    let other = submit(&writer, "other goal").await;
    let unrelated = calls.next().await;
    let key = id.clone();
    writer
        .call(move |s| s.revise_requirement(admin("change"), &key, 1, "new goal"))
        .await
        .unwrap();
    timeout(Duration::from_secs(3), old.cancel.cancelled())
        .await
        .unwrap();
    let fresh = calls.next().await;
    assert!(
        fresh
            .request
            .context
            .contains(r#""previous_goal":"old goal""#)
    );
    assert!(fresh.request.context.contains(r#""goal":"new goal""#));
    assert!(!unrelated.cancel.is_cancelled());
    fresh.send(plan());
    unrelated.send(AgentResult::Planner(Plan::default()));
    assert_eq!(
        wait_state(&writer, &id, PlanningState::Planned)
            .await
            .version,
        2
    );
    wait_state(&writer, &other.requirement_id, PlanningState::Planned).await;
    stop.cancel();
    run.await.unwrap().unwrap();
    removed(&old.path).await;
    assert_eq!(
        writer
            .call(|s| s.project_status(admin("status"), None))
            .await
            .unwrap()
            .tasks
            .len(),
        1
    );
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn interruption_drains_all_reservations_without_consuming_the_attempt_budget() {
    let (writer, owner) = database().await;
    for key in ["a", "b", "c", "d", "e", "f"] {
        submit(&writer, key).await;
    }
    let stop = CancellationToken::new();
    let (planner, mut calls) = agent();
    let run = start_planner(writer.clone(), "survey".into(), planner, stop.clone());
    let mut active = vec![];
    for _ in 0..4 {
        active.push(calls.next().await);
    }
    assert!(calls.none());
    stop.cancel();
    timeout(Duration::from_secs(3), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    for job in active {
        assert!(job.cancel.is_cancelled());
        removed(&job.path).await;
    }
    let status = writer
        .call(|s| s.project_status(admin("state"), None))
        .await
        .unwrap();
    assert!(
        status.requirements.iter().all(
            |r| r.current.state == PlanningState::PendingPlan && r.current.last_error.is_none()
        )
    );
    let stop = CancellationToken::new();
    let (planner, mut calls) = agent();
    let run = start_planner(writer.clone(), "survey".into(), planner, stop.clone());
    for _ in 0..6 {
        let next = calls.next().await;
        assert!(next.request.context.contains(r#""failures":0"#));
        next.send(AgentResult::Planner(Plan::default()));
    }
    for saved in status.requirements {
        wait_state(&writer, &saved.requirement_id, PlanningState::Planned).await;
    }
    stop.cancel();
    run.await.unwrap().unwrap();
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn timed_retries_and_administrator_retry_run_without_another_edit_or_poll() {
    let (writer, owner) = database().await;
    let id = submit(&writer, "goal").await.requirement_id;
    let stop = CancellationToken::new();
    let (planner, mut calls) = agent();
    let run = start_planner(writer.clone(), "survey".into(), planner, stop.clone());
    let first = calls.next().await;
    let began = tokio::time::Instant::now();
    first.fail();
    let second = calls.next().await;
    assert!(began.elapsed() >= Duration::from_millis(950));
    assert!(second.request.context.contains("timed out"));
    second.send(
        AgentResult::parse(
            AgentRole::Planner,
            br#"{"tasks":[{"id":"x","payload":0,"depends_on":["x"]}]}"#,
        )
        .unwrap(),
    );
    let third = calls.next().await;
    assert!(began.elapsed() >= Duration::from_millis(2900));
    assert!(third.request.context.contains("cycle"));
    third.fail();
    let failure = wait_state(&writer, &id, PlanningState::PlanFailed)
        .await
        .failure_id
        .unwrap();
    assert!(calls.none());
    let key = id.clone();
    writer
        .call(move |s| s.retry_planning(admin("retry"), &key, 1, &failure))
        .await
        .unwrap();
    let reset = calls.next().await;
    assert!(reset.request.context.contains(r#""failures":0"#));
    reset.send(plan());
    wait_state(&writer, &id, PlanningState::Planned).await;
    stop.cancel();
    run.await.unwrap().unwrap();
    owner.shutdown().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn external_planner_creates_a_claimable_graph_before_any_slave_connects() {
    use swarmit::process::Process;
    let (writer, owner) = database().await;
    let process=Process{
        program:"/bin/sh".into(),
        args:vec!["-c".into(),r#"cat > in; grep -q '"role":"planner"' in || exit 4; printf '%s' '{"tasks":[{"id":"root","depends_on":[],"payload":{"n":9007199254740993}}]}'"#.into()],
        env:vec![],timeout_ms:3000,max_output_bytes:4096
    };
    let stop = CancellationToken::new();
    let run = start_planner(writer.clone(), "survey".into(), process, stop.clone());
    let id = submit(&writer, "new project").await.requirement_id;
    wait_state(&writer, &id, PlanningState::Planned).await;
    let task = writer
        .call(|s| Ok(claim(s, "slave", "fresh")))
        .await
        .unwrap();
    assert_eq!(task.payload, br#"{"n":9007199254740993}"#);
    stop.cancel();
    run.await.unwrap().unwrap();
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancellation_during_the_reservation_waits_for_commit_then_reopens_without_running() {
    use std::sync::{Arc, Mutex, mpsc};
    let (started, waiting) = tokio::sync::oneshot::channel();
    let (resume, gate) = mpsc::channel();
    let hook = Arc::new(Mutex::new(
        None::<(tokio::sync::oneshot::Sender<()>, mpsc::Receiver<()>)>,
    ));
    let check = hook.clone();
    let (writer, owner) = Writer::start(move || {
        Store::open_with_clock(":memory:", LeasePolicy::default(), move || {
            if let Some((started, gate)) = check.lock().unwrap().take() {
                started.send(()).unwrap();
                gate.recv_timeout(Duration::from_secs(3)).unwrap();
            }
            100
        })
    })
    .await
    .unwrap();
    let id = submit(&writer, "goal").await.requirement_id;
    *hook.lock().unwrap() = Some((started, gate));
    let stop = CancellationToken::new();
    let (planner, mut calls) = agent();
    let run = start_planner(writer.clone(), "survey".into(), planner, stop.clone());
    timeout(Duration::from_secs(3), waiting)
        .await
        .unwrap()
        .unwrap();
    stop.cancel();
    resume.send(()).unwrap();
    timeout(Duration::from_secs(3), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        calls.none(),
        "no process may start after the caller stopped"
    );
    let saved = wait_state(&writer, &id, PlanningState::PendingPlan).await;
    assert!(saved.last_error.is_none());
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_second_driver_cannot_bypass_the_limit_or_steal_notifications() {
    use swarmit::{runtime::RuntimeError, writer::WriterError};
    let (writer, owner) = database().await;
    let id = submit(&writer, "goal").await.requirement_id;
    let stop = CancellationToken::new();
    let (planner, mut calls) = agent();
    let run = start_planner(writer.clone(), "survey".into(), planner, stop.clone());
    let active = calls.next().await;
    let (duplicate, _) = agent();
    let second = start_planner(writer.clone(), "survey".into(), duplicate, stop.clone());
    assert!(matches!(
        timeout(Duration::from_secs(2), second)
            .await
            .unwrap()
            .unwrap(),
        Err(RuntimeError::Writer(WriterError::Store(
            Error::PlannerActive
        )))
    ));
    assert!(!active.cancel.is_cancelled());
    stop.cancel();
    run.await.unwrap().unwrap();
    let stop = CancellationToken::new();
    let (planner, mut calls) = agent();
    let new = start_planner(writer.clone(), "survey".into(), planner, stop.clone());
    calls.next().await.send(plan());
    wait_state(&writer, &id, PlanningState::Planned).await;
    stop.cancel();
    new.await.unwrap().unwrap();
    owner.shutdown().await.unwrap();
}

#[test]
fn a_busy_blocking_pool_cannot_strand_reservations_during_startup_or_cleanup() {
    for during_cleanup in [false, true] {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (writer, owner) = database().await;
            let stop = CancellationToken::new();
            let (planner, mut calls) = agent();
            let run = start_planner(writer.clone(), "survey".into(), planner, stop.clone());
            let active = if during_cleanup {
                let id = submit(&writer, "goal").await.requirement_id;
                Some((id, calls.next().await))
            } else {
                None
            };
            let (release, blocked) = std::sync::mpsc::channel::<()>();
            let (entered, started) = tokio::sync::oneshot::channel();
            let held = tokio::task::spawn_blocking(move || {
                entered.send(()).unwrap();
                let _ = blocked.recv();
            });
            started.await.unwrap();
            let id = if let Some((key, _)) = &active {
                key.clone()
            } else {
                let key = submit(&writer, "goal").await.requirement_id;
                wait_state(&writer, &key, PlanningState::Planning).await;
                key
            };
            stop.cancel();
            timeout(Duration::from_secs(2), run)
                .await
                .expect("driver cancelled while pool was full")
                .unwrap()
                .unwrap();
            assert!(calls.none());
            wait_state(&writer, &id, PlanningState::PendingPlan).await;
            release.send(()).unwrap();
            held.await.unwrap();
            if let Some((_, job)) = active {
                removed(&job.path).await;
            }
            owner.shutdown().await.unwrap();
        });
    }
}

#[tokio::test]
async fn a_failed_adoption_releases_the_reservation_if_the_database_is_still_usable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.db");
    drop(Store::open(&path).unwrap());
    rusqlite::Connection::open(&path).unwrap().execute_batch(
        "CREATE TRIGGER reject_adoption BEFORE INSERT ON tasks BEGIN SELECT RAISE(ABORT,'test failure'); END;"
    ).unwrap();
    let db = path.clone();
    let (writer, owner) = Writer::start(move || Store::open(db)).await.unwrap();
    let stop = CancellationToken::new();
    let (planner, mut calls) = agent();
    let run = start_planner(writer.clone(), "survey".into(), planner, stop.clone());
    let id = submit(&writer, "goal").await.requirement_id;
    let active = calls.next().await;
    active.send(plan());
    assert!(
        timeout(Duration::from_secs(3), run)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    let saved = wait_state(&writer, &id, PlanningState::PendingPlan).await;
    assert!(saved.last_error.is_none());
    owner.shutdown().await.unwrap();
}
