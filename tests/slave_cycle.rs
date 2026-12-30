#[path = "common/agent.rs"]
mod agent;
mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/slave.rs"]
mod slave;
#[path = "common/service.rs"]
mod support;

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use swarmit::{
    agent::{AgentResult, AgentRole},
    rpc::{ClaimTaskRequest, ClaimTaskResponse, claim_task_response::Result as Outcome},
    service::Master,
    slave::{Error, Runner},
    store::{LeasePolicy, Store},
};
use tokio::{
    sync::mpsc,
    time::{self, Instant},
};
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{NamedService, UnaryService},
};

fn reply(bytes: &[u8]) -> AgentResult {
    AgentResult::parse(AgentRole::Worker, bytes).unwrap()
}

struct Seen {
    at: Instant,
    key: String,
    outcome: Outcome,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    DropWait,
    LoseRenewal,
    LostRejection,
    FirstRejectionLost,
    CancelConfirmation,
    LongWait,
}

impl Mode {
    fn loses_rejection(self) -> bool {
        matches!(
            self,
            Mode::LostRejection | Mode::FirstRejectionLost | Mode::CancelConfirmation
        )
    }
}

#[derive(Clone)]
struct Observer {
    master: Master,
    mode: Mode,
    calls: Arc<AtomicUsize>,
    rejected: Arc<AtomicUsize>,
    recovered: CancellationToken,
    renewed: CancellationToken,
    expire_before_reclaim: Option<Arc<AtomicI64>>,
    claims: mpsc::UnboundedSender<Seen>,
}

impl NamedService for Observer {
    const NAME: &'static str = "swarmit.v1.MasterService";
}

impl Service<http::Request<Body>> for Observer {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let proxy = self.clone();
        Box::pin(async move {
            if request.uri().path().ends_with("/ClaimTask") {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                return Ok(grpc.unary(proxy, request).await);
            }
            if (proxy.mode == Mode::LoseRenewal || proxy.mode.loses_rejection())
                && request.uri().path().ends_with("/RenewLease")
            {
                // Hide renewal responses until the first heartbeat has
                // stopped. The next heartbeat must extend the live lease.
                let resumed =
                    proxy.recovered.is_cancelled() && proxy.calls.load(Ordering::SeqCst) >= 2;
                let reply = proxy.master.grpc_service().call(request).await?;
                if resumed {
                    if !reply.headers().contains_key("grpc-status") {
                        proxy.renewed.cancel();
                    }
                    return Ok(reply);
                }
                return Ok(tonic::Status::unavailable("lost renewal").into_http());
            }
            if proxy.mode.loses_rejection() && request.uri().path().ends_with("/DeliverTask") {
                if proxy.mode == Mode::FirstRejectionLost && proxy.calls.load(Ordering::SeqCst) == 2
                {
                    // Don't allow the correction to commit until the real
                    // Master has accepted a new heartbeat on this binding.
                    time::timeout(Duration::from_secs(4), proxy.renewed.cancelled())
                        .await
                        .unwrap();
                }
                let reply = proxy.master.grpc_service().call(request).await?;
                if reply.headers().contains_key("swarmit-rejection-bin") {
                    let n = proxy.rejected.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        // Hold the first rejection past local expiry.
                        proxy.recovered.cancelled().await;
                    }
                    let drops = if proxy.mode == Mode::FirstRejectionLost {
                        1
                    } else {
                        4
                    };
                    if n < drops {
                        return Ok(tonic::Status::unavailable("lost rejection").into_http());
                    }
                    proxy.recovered.cancel();
                    if proxy.mode == Mode::CancelConfirmation {
                        return Ok(tonic::Status::unavailable("still offline").into_http());
                    }
                }
                return Ok(reply);
            }
            proxy.master.grpc_service().call(request).await
        })
    }
}

impl UnaryService<ClaimTaskRequest> for Observer {
    type Response = ClaimTaskResponse;
    type Future = BoxFuture<Response<Self::Response>, tonic::Status>;
    fn call(&mut self, request: Request<ClaimTaskRequest>) -> Self::Future {
        let proxy = self.clone();
        Box::pin(async move {
            let key = request.get_ref().request_id.clone();
            if proxy.recovered.is_cancelled()
                && let Some(clock) = &proxy.expire_before_reclaim
            {
                clock.store(300_000, Ordering::SeqCst);
            }
            let mut reply = proxy.master.claim_task(request).await?;
            let outcome = reply.get_mut().result.as_mut().unwrap();
            let n = proxy.calls.fetch_add(1, Ordering::SeqCst);
            match outcome {
                Outcome::Wait(wait) if proxy.mode == Mode::DropWait => wait.retry_after_ms = 40,
                Outcome::Blocked(blocked) => blocked.retry_after_ms = 100,
                Outcome::Assigned(task) if proxy.mode == Mode::LoseRenewal && n < 2 => {
                    task.expires_at = task.observed_at + if n == 0 { 800 } else { 400 };
                }
                Outcome::Assigned(task) if proxy.mode.loses_rejection() && n == 0 => {
                    task.expires_at = task.observed_at + 800;
                }
                Outcome::Assigned(task) if proxy.mode == Mode::FirstRejectionLost && n == 1 => {
                    task.expires_at = task.observed_at + 2000;
                }
                _ => (),
            }
            proxy
                .claims
                .send(Seen {
                    at: Instant::now(),
                    key,
                    outcome: outcome.clone(),
                })
                .unwrap();
            if proxy.mode == Mode::DropWait && n < 3 {
                return Err(tonic::Status::unavailable("lost poll"));
            }
            Ok(reply)
        })
    }
}

struct Observations(mpsc::UnboundedReceiver<Seen>, CancellationToken);
impl Observations {
    async fn next(&mut self) -> Seen {
        time::timeout(Duration::from_secs(8), self.0.recv())
            .await
            .unwrap()
            .unwrap()
    }
}

async fn cancel_idle(
    stop: CancellationToken,
    job: tokio::task::JoinHandle<swarmit::slave::Result<()>>,
) {
    stop.cancel();
    let result = time::timeout(Duration::from_millis(500), job)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(Error::Cancelled)));
}

async fn observe(master: Master, mode: Mode) -> (grpc::Running, Observations) {
    observe_with_expiry(master, mode, None).await
}

async fn observe_with_expiry(
    master: Master,
    mode: Mode,
    expire_before_reclaim: Option<Arc<AtomicI64>>,
) -> (grpc::Running, Observations) {
    let (claims, rx) = mpsc::unbounded_channel();
    let proxy = Observer {
        master,
        mode,
        claims,
        calls: Default::default(),
        rejected: Default::default(),
        recovered: CancellationToken::new(),
        renewed: CancellationToken::new(),
        expire_before_reclaim,
    };
    let recovered = proxy.recovered.clone();
    let live = grpc::Running::launch(|listener, stop| {
        tonic::transport::Server::builder()
            .add_service(proxy)
            .serve_with_incoming_shutdown(
                tonic::transport::server::TcpIncoming::from(listener),
                stop.cancelled_owned(),
            )
    })
    .await;
    (live, Observations(rx, recovered))
}

#[tokio::test]
async fn an_empty_project_accepts_successive_batches_without_restarting_the_slave() {
    let (master, _, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let (live, mut claims) = observe(master, Mode::LongWait).await;
    let scratch = tempfile::tempdir().unwrap();
    let (agent, mut calls) = agent::agent();
    let runner = Runner::new(
        slave::remote(&live, "worker").await,
        agent,
        scratch.path(),
        None,
    );
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let job = tokio::spawn(async move { runner.run(&signal).await });

    for name in ["first", "second"] {
        let idle = claims.next().await;
        assert!(matches!(idle.outcome, Outcome::Complete(_)));
        assert!(calls.none());
        let id = writer
            .call(move |s| Ok(common::add(s, name, b"null", &[])))
            .await
            .unwrap();
        let assigned = claims.next().await;
        assert_ne!(assigned.key, idle.key);
        assert!(assigned.at - idle.at >= Duration::from_secs(1));
        let Outcome::Assigned(task) = assigned.outcome else {
            panic!("expected the newly added task")
        };
        assert_eq!(task.task_id, id);
        calls
            .next()
            .await
            .send(reply(br#"{"outcome":"SUCCESS","outputs":null}"#));
    }
    assert!(matches!(claims.next().await.outcome, Outcome::Complete(_)));
    time::sleep(Duration::from_millis(15)).await;
    cancel_idle(stop, job).await;
    assert!(calls.none());
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn wait_replays_one_claim_then_blocked_polls_resume_with_admin_guidance() {
    let (master, _, writer, thread) = support::setup(|| {
        let mut s = Store::open(":memory:")?;
        let input = common::add(&mut s, "input", b"null", &[]);
        common::add(&mut s, "job", br#""pick""#, &[&input]);
        Ok(s)
    })
    .await;
    let first = writer
        .call(|s| Ok(common::claim(s, "next", "peer")))
        .await
        .unwrap();
    let (live, mut claims) = observe(master, Mode::DropWait).await;
    let scratch = tempfile::tempdir().unwrap();
    let (agent, mut calls) = agent::agent();
    let runner = Runner::new(
        slave::remote(&live, "worker").await,
        agent,
        scratch.path(),
        None,
    );
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let job = tokio::spawn(async move { runner.run(&signal).await });
    let wait = claims.next().await;
    assert!(matches!(wait.outcome, Outcome::Wait(_)));
    writer
        .call(move |s| Ok(common::success(s, "next", "finish", &first, b"42")))
        .await
        .unwrap();

    // Even though work is now available, the lost WAIT receipt must be
    // recovered with its old ID before a new poll can see the assignment.
    let mut last = wait.at;
    for _ in 0..3 {
        let seen = claims.next().await;
        assert_eq!(seen.key, wait.key);
        assert!(matches!(seen.outcome, Outcome::Wait(_)));
        last = seen.at;
    }
    let assigned = claims.next().await;
    assert!(assigned.at - last >= Duration::from_millis(40));
    assert_ne!(assigned.key, wait.key);
    let Outcome::Assigned(task) = assigned.outcome else {
        panic!()
    };
    let first = calls.next().await;
    let ctx: serde_json::Value = serde_json::from_str(&first.request.context).unwrap();
    assert_eq!(ctx["task_id"], task.task_id);
    first.send(reply(
        br#"{"outcome":"FAILURE","reason":"consent unknown","help_request":"Approved IDs?"}"#,
    ));
    let blocked = claims.next().await;
    let again = claims.next().await;
    assert!(again.at - blocked.at >= Duration::from_millis(100));
    assert_ne!(blocked.key, again.key);
    assert_eq!(again.outcome, blocked.outcome);
    let Outcome::Blocked(details) = blocked.outcome else {
        panic!()
    };
    assert_eq!(details.blockers[0].task_id, task.task_id);
    assert_eq!(details.blockers[0].reason, "consent unknown");
    assert!(calls.none());

    writer
        .call(|s| {
            let failed = s.list_failed_tasks(common::admin("list"))?.remove(0);
            s.retry_task(
                common::admin("answer"),
                &failed.task_id,
                failed.node_version,
                Some("Use r42"),
            )
        })
        .await
        .unwrap();
    let second = calls.next().await;
    let mut resumed = claims.next().await;
    while matches!(resumed.outcome, Outcome::Blocked(_)) {
        resumed = claims.next().await;
    }
    assert!(matches!(resumed.outcome, Outcome::Assigned(_)));
    let ctx: serde_json::Value = serde_json::from_str(&second.request.context).unwrap();
    assert_eq!(ctx["guidance"], "Use r42");
    assert_eq!(ctx["last_failure"]["help_request"], "Approved IDs?");
    assert_eq!(ctx["task_id"], task.task_id);
    second.send(reply(br#"{"outcome":"SUCCESS","outputs":null}"#));
    assert!(matches!(claims.next().await.outcome, Outcome::Complete(_)));
    cancel_idle(stop, job).await;
    assert!(calls.none());
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_abandoned_lease_returned_after_reconnect_cannot_restart_the_worker() {
    let clock = Arc::new(AtomicI64::new(0));
    let now = clock.clone();
    let (master, _, _, thread) = support::setup(move || {
        let mut s = Store::open_with_clock(":memory:", LeasePolicy::default(), move || {
            now.load(Ordering::SeqCst)
        })?;
        common::add(&mut s, "job", b"null", &[]);
        Ok(s)
    })
    .await;
    let (live, mut claims) = observe(master, Mode::LoseRenewal).await;
    let scratch = tempfile::tempdir().unwrap();
    let (agent, mut calls) = agent::agent();
    let runner = Runner::new(
        slave::remote(&live, "worker").await,
        agent,
        scratch.path(),
        None,
    );
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let job = tokio::spawn(async move { runner.run(&signal).await });
    let Outcome::Assigned(first) = claims.next().await.outcome else {
        panic!()
    };
    let work = calls.next().await;
    clock.store(100_000, Ordering::SeqCst);
    let reused = claims.next().await;
    assert!(work.cancel.is_cancelled());
    let Outcome::Assigned(second) = reused.outcome else {
        panic!()
    };
    assert_eq!(first.lease_id, second.lease_id);
    clock.store(500_000, Ordering::SeqCst);
    let fresh = claims.next().await;
    assert!(fresh.at - reused.at >= Duration::from_millis(300));
    let Outcome::Assigned(third) = fresh.outcome else {
        panic!()
    };
    assert_ne!(third.lease_id, first.lease_id);
    let actual = calls.next().await;
    let ctx: serde_json::Value = serde_json::from_str(&actual.request.context).unwrap();
    assert!(ctx["last_failure"]["reason"].is_string());
    actual.send(reply(br#"{"outcome":"SUCCESS","outputs":null}"#));
    assert!(matches!(claims.next().await.outcome, Outcome::Complete(_)));
    cancel_idle(stop, job).await;
    assert!(calls.none());
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_late_split_rejection_reports_once_only_under_the_reclaimed_lease() {
    delayed_rejection(Mode::LostRejection, Expiry::Never).await;
}

#[tokio::test]
async fn a_rejection_recovered_during_the_final_lookup_is_also_reported() {
    delayed_rejection(Mode::FirstRejectionLost, Expiry::Never).await;
}

#[tokio::test]
async fn a_delayed_lease_lost_receipt_allows_a_fresh_attempt() {
    delayed_rejection(Mode::LostRejection, Expiry::BeforeDelivery).await;
}

#[tokio::test]
async fn a_recovered_rejection_is_not_reported_on_the_next_lease() {
    delayed_rejection(Mode::LostRejection, Expiry::BeforeReclaim).await;
}

#[tokio::test]
async fn shutdown_during_confirmation_preserves_the_unresolved_request() {
    delayed_rejection(Mode::CancelConfirmation, Expiry::Never).await;
}

#[derive(PartialEq)]
enum Expiry {
    Never,
    BeforeDelivery,
    BeforeReclaim,
}

async fn delayed_rejection(mode: Mode, expire: Expiry) {
    let clock = Arc::new(AtomicI64::new(0));
    let now = clock.clone();
    let (master, _, _, thread) = support::setup(move || {
        let mut s = Store::open_with_clock(":memory:", LeasePolicy::default(), move || {
            now.load(Ordering::SeqCst)
        })?;
        common::add(&mut s, "job", b"null", &[]);
        Ok(s)
    })
    .await;
    let (live, mut claims) = observe_with_expiry(
        master,
        mode,
        (expire == Expiry::BeforeReclaim).then(|| clock.clone()),
    )
    .await;
    let scratch = tempfile::tempdir().unwrap();
    let (agent, mut calls) = agent::agent();
    let runner = Runner::new(
        slave::remote(&live, "worker").await,
        agent,
        scratch.path(),
        None,
    );
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let job = tokio::spawn(async move { runner.run(&signal).await });
    let Outcome::Assigned(first) = claims.next().await.outcome else {
        panic!()
    };
    let call = calls.next().await;
    if expire == Expiry::BeforeDelivery {
        clock.store(300_000, Ordering::SeqCst);
    }
    call.send(reply(
        br#"{"outcome":"SPLIT","tasks":[{"id":"bad","depends_on":["bad"],"payload":null}]}"#,
    ));
    time::timeout(Duration::from_secs(8), claims.1.cancelled())
        .await
        .unwrap();
    if mode == Mode::CancelConfirmation {
        stop.cancel();
        let result = time::timeout(Duration::from_secs(2), job)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(result,Err(Error::Unconfirmed{cause,..}) if matches!(*cause, Error::Cancelled))
        );
        assert!(calls.none());
        assert!(claims.0.try_recv().is_err());
        live.close().await;
        thread.shutdown().await.unwrap();
        return;
    }
    if expire == Expiry::Never {
        let Outcome::Assigned(reused) = claims.next().await.outcome else {
            panic!()
        };
        assert_eq!(reused.lease_id, first.lease_id);
    }
    let Outcome::Assigned(fresh) = claims.next().await.outcome else {
        panic!()
    };
    assert_ne!(fresh.lease_id, first.lease_id);
    let next = calls.next().await;
    let ctx: serde_json::Value = serde_json::from_str(&next.request.context).unwrap();
    assert_eq!(
        ctx["last_failure"]["reason"]
            .as_str()
            .unwrap()
            .contains("CYCLE"),
        expire == Expiry::Never
    );
    next.send(reply(br#"{"outcome":"SUCCESS","outputs":true}"#));
    assert!(matches!(claims.next().await.outcome, Outcome::Complete(_)));
    cancel_idle(stop, job).await;
    assert!(calls.none());
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancellation_interrupts_an_idle_poll_without_starting_a_worker() {
    let (master, _, _, thread) = support::setup(|| {
        let mut s = Store::open(":memory:")?;
        common::add(&mut s, "job", b"null", &[]);
        common::claim(&mut s, "next", "peer");
        Ok(s)
    })
    .await;
    let (live, mut claims) = observe(master, Mode::LongWait).await;
    let scratch = tempfile::tempdir().unwrap();
    let (agent, mut calls) = agent::agent();
    let runner = Runner::new(
        slave::remote(&live, "worker").await,
        agent,
        scratch.path(),
        None,
    );
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let job = tokio::spawn(async move { runner.run(&signal).await });
    assert!(matches!(claims.next().await.outcome, Outcome::Wait(_)));
    time::sleep(Duration::from_millis(15)).await;
    cancel_idle(stop, job).await;
    assert!(calls.none());
    live.close().await;
    thread.shutdown().await.unwrap();
}
