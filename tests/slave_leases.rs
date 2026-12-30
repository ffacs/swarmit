mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/slave.rs"]
mod slave;
#[path = "common/service.rs"]
mod support;
use common::*;
use slave::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};
use swarmit::{slave::Error, store::*};
use tokio::time::Instant;

#[tokio::test]
async fn heartbeat_replay_returns_only_the_remaining_lifetime_and_expired_work_is_fenced() {
    let base = 1_000_000_000_000;
    let clock = Arc::new(AtomicI64::new(base));
    let now = clock.clone();
    let (server, _, _, thread) = support::setup(move || {
        let mut s = Store::open_with_clock(
            ":memory:",
            LeasePolicy {
                duration_ms: 30_000,
                max_attempts: 3,
            },
            move || now.load(Ordering::Relaxed),
        )?;
        add(&mut s, "job", b" 9007199254740993 ", &[]);
        Ok(s)
    })
    .await;
    let live = grpc::Running::start(server).await;
    let holder = remote(&live, "worker").await;
    let other = remote(&live, "next").await;
    let before = Instant::now();
    let lease = take(&holder, "first").await;
    assert_eq!(lease.task.payload, b" 9007199254740993 ");
    assert_eq!(lease.task.expires_at, base + 30_000);
    assert!(lease.deadline >= before + Duration::from_millis(29_999));
    assert!(lease.deadline <= Instant::now() + Duration::from_millis(29_999));
    let binding = &lease.task.binding;
    assert!(matches!(
        other.claim("wait").await.unwrap(),
        Claim::Wait { .. }
    ));
    assert!(matches!(
        other.renew("foreign", binding, lease.deadline).await,
        Err(Error::LeaseLost)
    ));
    clock.store(base + 15_000, Ordering::Relaxed);
    let beat = holder.renew("beat", binding, lease.deadline).await.unwrap();
    assert_eq!(beat.expires_at, base + 45_000);
    clock.store(base + 40_000, Ordering::Relaxed);
    let start = Instant::now();
    let replay = holder.renew("beat", binding, beat.deadline).await.unwrap();
    assert_eq!(replay.expires_at, beat.expires_at);
    assert!(replay.deadline >= start + Duration::from_millis(4999));
    assert!(replay.deadline <= Instant::now() + Duration::from_millis(4999));
    for id in ["first", "reuse"] {
        let again = take(&holder, id).await;
        assert_eq!(again.task.binding, *binding);
        assert!(again.deadline <= Instant::now() + Duration::from_secs(5));
    }
    // A locally expired request must not extend a remotely live lease.
    assert!(matches!(
        holder.renew("late", binding, Instant::now()).await,
        Err(Error::LeaseLost)
    ));
    clock.store(base + 44_999, Ordering::Relaxed);
    assert!(matches!(holder.claim("first").await, Err(Error::LeaseLost)));
    assert!(matches!(
        holder.renew("beat", binding, beat.deadline).await,
        Err(Error::LeaseLost)
    ));
    clock.store(base + 45_000, Ordering::Relaxed);
    assert!(matches!(holder.claim("first").await, Err(Error::LeaseLost)));
    assert!(matches!(
        holder.renew("beat", binding, beat.deadline).await,
        Err(Error::LeaseLost)
    ));
    assert!(matches!(
        other.claim("wait").await.unwrap(),
        Claim::Wait { .. }
    ));
    let takeover = take(&other, "fresh").await;
    assert_ne!(takeover.task.binding.lease_id, binding.lease_id);
    assert_eq!(takeover.task.last_failure.unwrap().reason, "Lease expired");
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn blocked_and_complete_polls_keep_their_receipts_after_task_replacement() {
    let (server, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(server).await;
    let worker = remote(&live, "worker").await;
    assert_eq!(worker.claim("start").await.unwrap(), Claim::Complete);
    let (root, task) = writer
        .call(|s| {
            let root = add(s, "produce", b"null", &[]);
            let consumer = add(s, "consume", b" [true, null] ", &[&root]);
            let a = claim(s, "next", "enter");
            success(s, "next", "publish", &a, b" 42 ");
            let b = claim(s, "next", "consumer");
            s.deliver_task(
                slave("next", "ask"),
                &b.binding,
                &Outcome::Failure {
                    reason: "missing clearance".into(),
                    help_request: Some("Which IDs?".into()),
                },
            )?;
            Ok((root, consumer))
        })
        .await
        .unwrap();
    let blocked = worker.claim("blocked").await.unwrap();
    let Claim::Blocked {
        blockers,
        retry_after_ms,
        ..
    } = &blocked
    else {
        panic!()
    };
    assert_eq!(blockers[0].task_id, task);
    assert_eq!(blockers[0].reason, "missing clearance");
    assert!(*retry_after_ms > 0);
    let replacement = writer
        .call(move |s| {
            let list = s.list_failed_tasks(admin("review"))?;
            assert_eq!(list[0].failure.help_request.as_deref(), Some("Which IDs?"));
            s.delete_task(admin("remove"), &task, Some(list[0].node_version))?;
            Ok(add(s, "new", br#" [true, "r42"] "#, &[&root]))
        })
        .await
        .unwrap();
    assert_eq!(worker.claim("start").await.unwrap(), Claim::Complete);
    assert_eq!(worker.claim("blocked").await.unwrap(), blocked);
    let lease = take(&worker, "open").await;
    assert_eq!(lease.task.binding.task_id, replacement);
    assert_ne!(replacement, blockers[0].task_id);
    assert_eq!(lease.task.last_failure, None);
    assert_eq!(lease.task.inputs.values().next().unwrap(), b" 42 ");
    assert_eq!(lease.task.payload, br#" [true, "r42"] "#);
    auth.replace(br#"{"principals":[]}"#).unwrap();
    assert!(
        matches!(worker.claim("open").await,Err(Error::Rpc(s)) if s.code()==tonic::Code::Unauthenticated)
    );
    live.close().await;
    thread.shutdown().await.unwrap();
}
