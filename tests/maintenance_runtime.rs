mod common;
#[path = "common/agent.rs"]
mod mock;

use common::*;
use mock::*;
use std::time::Duration;
use swarmit::{
    agent::{AgentResult, AgentRole},
    runtime::{RuntimeError, start_maintainer},
    store::*,
    writer::{Writer, WriterError, WriterThread},
};
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::CancellationToken;

async fn database() -> (Writer, WriterThread) {
    Writer::start(|| {
        let mut store = Store::open(":memory:")?;
        store.configure_project("survey", &[])?;
        Ok(store)
    })
    .await
    .unwrap()
}

async fn status(writer: &Writer) -> ProjectStatus {
    writer
        .call(|s| s.project_status(admin("status")))
        .await
        .unwrap()
}

async fn complete(writer: &Writer) {
    timeout(Duration::from_secs(3), async {
        while !status(writer).await.project_complete {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("review released");
}

fn proposal() -> AgentResult {
    AgentResult::parse(AgentRole::Maintainer,
        br#"{"operations":[{"op":"ADD_NODE","node":{"id":"extra","payload":"review result","depends_on":[]}}]}"#
    ).unwrap()
}

#[tokio::test]
async fn additions_claims_deliveries_and_idle_polls_cannot_trigger_a_review() {
    let (writer, owner) = database().await;
    let (agent, mut calls) = agent();
    let stop = CancellationToken::new();
    let timer = start_maintainer(
        writer.clone(),
        "survey".into(),
        agent,
        Duration::from_secs(3600),
        stop.clone(),
    );
    writer
        .call(|s| {
            add(s, "manual", b"0", &[]);
            let assignment = claim(s, "s", "c");
            success(s, "s", "d", &assignment, b"false");
            add(s, "running", b"1", &[]);
            claim(s, "other", "hold");
            Ok(())
        })
        .await
        .unwrap();
    for i in 0..5 {
        assert!(matches!(
            writer
                .call(move |s| s.claim_task(slave("idle", &i.to_string())))
                .await
                .unwrap(),
            Claim::Wait { .. }
        ));
    }
    assert!(!status(&writer).await.project_complete);
    stop.cancel();
    timer.await.unwrap().unwrap();
    assert!(calls.none());
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn slow_review_keeps_ready_work_claimable_and_stale_proposals_wait_for_the_next_tick() {
    let (writer, owner) = database().await;
    let task = writer
        .call(|s| Ok(add(s, "manual", b"0", &[])))
        .await
        .unwrap();
    let (agent, mut calls) = agent();
    let stop = CancellationToken::new();
    let interval = Duration::from_millis(150);
    let start = Instant::now();
    let timer = start_maintainer(
        writer.clone(),
        "survey".into(),
        agent,
        interval,
        stop.clone(),
    );
    let first = calls.next().await;
    assert!(start.elapsed() >= interval);
    assert_eq!(first.request.role, AgentRole::Maintainer);
    assert!(first.request.context.contains(&task));
    let dir = first.path.clone();
    writer
        .call(move |s| {
            let assignment = claim(s, "s", "c");
            assert_eq!(assignment.binding.task_id, task);
            success(s, "s", "d", &assignment, b"23");
            Ok(())
        })
        .await
        .unwrap();
    assert!(matches!(
        writer
            .call(|s| s.claim_task(slave("idle", "wait")))
            .await
            .unwrap(),
        Claim::Wait { .. }
    ));
    sleep(interval * 2).await;
    assert!(calls.none());
    let mut stale = MaintenanceProposal::default();
    stale
        .relied_on
        .push(status(&writer).await.tasks[0].task_id.clone());
    let AgentResult::Maintainer(proposal) = proposal() else {
        panic!()
    };
    stale.operations = proposal.operations;
    first.send(AgentResult::Maintainer(stale));
    let second = calls.next().await;
    assert!(
        start.elapsed() >= interval * 4,
        "overlapping ticks were replayed"
    );
    assert!(!dir.exists());
    assert!(second.request.context.contains(r#""outputs":23"#));
    assert!(!second.request.context.contains("review result"));
    assert_eq!(status(&writer).await.tasks.len(), 1);
    second.send(AgentResult::Maintainer(MaintenanceProposal::default()));
    complete(&writer).await;
    stop.cancel();
    timer.await.unwrap().unwrap();
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_or_cancelled_reviews_leave_no_open_ticket_or_extra_node() {
    let (writer, owner) = database().await;
    let (agent, mut calls) = agent();
    let stop = CancellationToken::new();
    let period = Duration::from_millis(300);
    let timer = start_maintainer(writer.clone(), "survey".into(), agent, period, stop.clone());
    let failed = calls.next().await;
    assert!(!status(&writer).await.project_complete);
    failed.fail();
    complete(&writer).await;
    let active = calls.next().await;
    stop.cancel();
    timeout(Duration::from_secs(3), timer)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(active.cancel.is_cancelled());
    assert!(status(&writer).await.project_complete);
    assert!(status(&writer).await.tasks.is_empty());
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn only_one_timer_per_project_and_a_fresh_period_after_restart() {
    let (writer, owner) = database().await;
    let stop = CancellationToken::new();
    let (first, mut calls) = agent();
    let period = Duration::from_millis(80);
    let timer = start_maintainer(writer.clone(), "survey".into(), first, period, stop.clone());
    let _running = calls.next().await;
    let (duplicate, _) = agent();
    let duplicate = start_maintainer(
        writer.clone(),
        "survey".into(),
        duplicate,
        period,
        stop.clone(),
    );
    assert!(matches!(
        timeout(Duration::from_secs(3), duplicate)
            .await
            .unwrap()
            .unwrap(),
        Err(RuntimeError::Writer(WriterError::Store(Error::TimerActive)))
    ));
    stop.cancel();
    timer.await.unwrap().unwrap();

    let (next, mut calls) = agent();
    let restart = Instant::now();
    let stop = CancellationToken::new();
    let timer = start_maintainer(writer.clone(), "survey".into(), next, period, stop.clone());
    let active = calls.next().await;
    assert!(restart.elapsed() >= period);
    active.send(proposal());
    timeout(Duration::from_secs(2), async {
        while status(&writer).await.tasks.is_empty() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    timer.await.unwrap().unwrap();
    let claim = writer.call(|s| Ok(claim(s, "s", "claim"))).await.unwrap();
    assert_eq!(claim.payload, br#""review result""#);
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_period_does_not_reserve_and_closing_the_writer_stops_an_idle_timer() {
    let (writer, owner) = database().await;
    for period in [Duration::ZERO, Duration::MAX] {
        let (agent, _) = agent();
        assert!(matches!(
            start_maintainer(
                writer.clone(),
                "survey".into(),
                agent,
                period,
                CancellationToken::new()
            )
            .await
            .unwrap(),
            Err(RuntimeError::InvalidPeriod)
        ));
    }
    let (agent, _) = agent();
    let timer = start_maintainer(
        writer.clone(),
        "survey".into(),
        agent,
        Duration::from_secs(1000),
        CancellationToken::new(),
    );
    owner.shutdown().await.unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(2), timer)
            .await
            .unwrap()
            .unwrap(),
        Err(RuntimeError::Writer(WriterError::Stopped))
    ));
}

#[tokio::test]
async fn unknown_projects_fail_before_the_first_tick_and_writer_loss_cancels_an_active_review() {
    let (writer, owner) = database().await;
    let (missing, mut none) = agent();
    let timer = start_maintainer(
        writer.clone(),
        "unknown".into(),
        missing,
        Duration::from_secs(3600),
        CancellationToken::new(),
    );
    assert!(matches!(
        timeout(Duration::from_secs(2), timer)
            .await
            .unwrap()
            .unwrap(),
        Err(RuntimeError::Writer(WriterError::Store(
            Error::UnknownProject
        )))
    ));
    assert!(none.none());
    let (agent, mut calls) = agent();
    let timer = start_maintainer(
        writer.clone(),
        "survey".into(),
        agent,
        Duration::from_millis(50),
        CancellationToken::new(),
    );
    let running = calls.next().await;
    owner.shutdown().await.unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(2), timer)
            .await
            .unwrap()
            .unwrap(),
        Err(RuntimeError::Writer(WriterError::Stopped))
    ));
    assert!(running.cancel.is_cancelled());
}

#[tokio::test]
async fn trigger_wakes_maintainer_immediately_before_long_period() {
    use std::sync::Arc;
    use swarmit::runtime::start_maintainer_with_trigger;
    use tokio::sync::Notify;

    let (writer, owner) = database().await;
    let stop = CancellationToken::new();
    let trigger = Arc::new(Notify::new());
    let (agent, mut calls) = agent();
    let timer = start_maintainer_with_trigger(
        writer.clone(),
        "survey".into(),
        agent,
        Duration::from_secs(3600),
        trigger.clone(),
        stop.clone(),
    );
    // Give the loop a moment to register and park in select!.
    sleep(Duration::from_millis(30)).await;
    assert!(calls.none());
    trigger.notify_one();

    let active = timeout(Duration::from_secs(2), calls.next()).await.unwrap();
    active.send(proposal());
    timeout(Duration::from_secs(2), async {
        while status(&writer).await.tasks.is_empty() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    timer.await.unwrap().unwrap();
    owner.shutdown().await.unwrap();
}
