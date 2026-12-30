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
    rpc::{
        ClaimTaskRequest, ClaimTaskResponse, Dispatch, WaitForTaskRequest, WaitForTaskResponse,
        claim_task_response::Result as Claim, wait_for_task_response::Result as Outcome,
    },
    service::Master,
    slave::{Error, Runner},
    store::{LeasePolicy, Store},
};
use tokio::{
    sync::mpsc,
    time::{self, Instant},
};
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response,
    body::Body,
    codegen::{BoxFuture, BoxStream, Service, http},
    server::{NamedService, ServerStreamingService, UnaryService},
};

fn reply(bytes: &[u8]) -> AgentResult {
    AgentResult::parse(AgentRole::Worker, bytes).unwrap()
}

#[derive(Debug)]
struct Seen {
    at: Instant,
    key: String,
    outcome: Outcome,
}

#[derive(Debug)]
enum Event {
    Open(String),
    Notice(Seen),
    Claim(String),
    Assignment(Dispatch),
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    DropDispatch,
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
    claims: mpsc::UnboundedSender<Event>,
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
            if request.uri().path().ends_with("/WaitForTask") {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                return Ok(grpc.server_streaming(proxy, request).await);
            }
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

impl ServerStreamingService<WaitForTaskRequest> for Observer {
    type Response = WaitForTaskResponse;
    type ResponseStream = BoxStream<WaitForTaskResponse>;
    type Future = BoxFuture<Response<Self::ResponseStream>, tonic::Status>;
    fn call(&mut self, request: Request<WaitForTaskRequest>) -> Self::Future {
        let proxy = self.clone();
        Box::pin(async move {
            let key = request.get_ref().request_id.clone();
            proxy.claims.send(Event::Open(key.clone())).unwrap();
            if proxy.recovered.is_cancelled()
                && let Some(clock) = &proxy.expire_before_reclaim
            {
                clock.store(300_000, Ordering::SeqCst);
            }
            let reply = proxy.master.wait_for_task(request).await?;
            Ok(reply.map(|stream| -> Self::ResponseStream {
                Box::pin(stream.map(move |item| {
                    let message = item?;
                    let outcome = message.result.as_ref().expect("missing wait event");
                    proxy
                        .claims
                        .send(Event::Notice(Seen {
                            at: Instant::now(),
                            key: key.clone(),
                            outcome: outcome.clone(),
                        }))
                        .unwrap();
                    if proxy.mode == Mode::DropDispatch
                        && matches!(outcome, Outcome::Assigned(_))
                        && !proxy.recovered.is_cancelled()
                    {
                        // Lose the stream after the Master committed the binding.
                        proxy.recovered.cancel();
                        return Err(tonic::Status::unavailable("lost dispatch"));
                    }
                    Ok(message)
                }))
            }))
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
            proxy.claims.send(Event::Claim(key)).unwrap();
            let mut reply = proxy.master.claim_task(request).await?;
            let Some(Claim::Assigned(task)) = reply.get_mut().result.as_mut() else {
                panic!("ClaimTask must only replay an existing dispatch")
            };
            let n = proxy.calls.fetch_add(1, Ordering::SeqCst);
            match proxy.mode {
                Mode::LoseRenewal if n < 2 => {
                    task.expires_at = task.observed_at + if n == 0 { 800 } else { 400 };
                }
                mode if mode.loses_rejection() && n == 0 => {
                    task.expires_at = task.observed_at + 800;
                }
                Mode::FirstRejectionLost if n == 1 => {
                    task.expires_at = task.observed_at + 2000;
                }
                _ => (),
            }
            proxy
                .claims
                .send(Event::Assignment(Dispatch {
                    task_id: task.task_id.clone(),
                    lease_id: task.lease_id.clone(),
                }))
                .unwrap();
            if proxy.mode == Mode::DropDispatch && n < 2 {
                return Err(tonic::Status::unavailable("lost claim reply"));
            }
            Ok(reply)
        })
    }
}

struct Observations(mpsc::UnboundedReceiver<Event>, CancellationToken);
impl Observations {
    async fn event(&mut self) -> Event {
        time::timeout(Duration::from_secs(8), self.0.recv())
            .await
            .unwrap()
            .unwrap()
    }

    async fn next(&mut self) -> Seen {
        let Event::Open(key) = self.event().await else {
            panic!("expected a new wait stream")
        };
        self.update(&key).await
    }

    async fn update(&mut self, key: &str) -> Seen {
        let Event::Notice(seen) = self.event().await else {
            panic!("expected an update on the open stream")
        };
        assert_eq!(seen.key, key);
        if let Outcome::Assigned(dispatch) = &seen.outcome {
            self.fetch(key, dispatch).await;
        }
        seen
    }

    async fn fetch(&mut self, key: &str, dispatch: &Dispatch) {
        let Event::Claim(replay) = self.event().await else {
            panic!("expected a short ClaimTask to fetch the assignment")
        };
        assert_eq!(replay, key);
        let Event::Assignment(binding) = self.event().await else {
            panic!("expected the dispatched lease")
        };
        assert_eq!(&binding, dispatch);
    }

    async fn quiet(&mut self) {
        if let Ok(event) = time::timeout(Duration::from_millis(1200), self.0.recv()).await {
            panic!("unexpected activity while waiting for work: {event:?}");
        }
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
            .layer(axum::Extension(crate::support::credential("worker")))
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
async fn a_second_runner_with_the_same_enrollment_exits_before_starting_a_worker() {
    let (master, _, writer, thread) = support::setup(|| {
        let mut s = Store::open(":memory:")?;
        common::add(&mut s, "job", b"null", &[]);
        Ok(s)
    })
    .await;
    let live = grpc::Running::start(master).await;
    let scratch = tempfile::tempdir().unwrap();
    let remote = slave::remote(&live, "worker").await;
    let (agent, mut calls) = agent::agent();
    let first = Runner::new(remote.clone(), agent, scratch.path(), None);
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let job = tokio::spawn(async move { first.run(&signal).await });
    let work = calls.next().await;

    let (other, mut duplicates) = agent::agent();
    let second = Runner::new(remote, other, scratch.path(), None);
    let Err(Error::Rpc(error)) = time::timeout(Duration::from_secs(5), second.run(&stop))
        .await
        .unwrap()
    else {
        panic!("expected an instance conflict")
    };
    assert_eq!(error.code(), tonic::Code::AlreadyExists);
    assert_eq!(
        swarmit::service::rejection(&error).unwrap().code,
        "INSTANCE_CONFLICT"
    );
    assert!(duplicates.none());
    assert!(!work.cancel.is_cancelled());
    work.send(reply(br#"{"outcome":"SUCCESS","outputs":true}"#));
    time::timeout(Duration::from_secs(5), async {
        while !writer
            .call(|s| s.project_status(common::admin("check")))
            .await
            .unwrap()
            .project_complete
        {
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    cancel_idle(stop, job).await;
    assert!(calls.none());
    live.close().await;
    thread.shutdown().await.unwrap();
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

    let mut previous = None;
    for name in ["first", "second"] {
        let idle = claims.next().await;
        assert!(matches!(idle.outcome, Outcome::Complete(_)));
        assert_ne!(previous.as_ref(), Some(&idle.key));
        claims.quiet().await;
        assert!(calls.none());
        let id = writer
            .call(move |s| Ok(common::add(s, name, b"null", &[])))
            .await
            .unwrap();
        let assigned = claims.update(&idle.key).await;
        previous = Some(idle.key);
        let Outcome::Assigned(task) = assigned.outcome else {
            panic!("expected the newly added task")
        };
        assert_eq!(task.task_id, id);
        calls
            .next()
            .await
            .send(reply(br#"{"outcome":"SUCCESS","outputs":null}"#));
    }
    let idle = claims.next().await;
    assert!(matches!(idle.outcome, Outcome::Complete(_)));
    assert_ne!(previous.as_ref(), Some(&idle.key));
    time::sleep(Duration::from_millis(15)).await;
    cancel_idle(stop, job).await;
    assert!(calls.none());
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_lost_dispatch_replays_the_lease_and_a_blocked_stream_resumes_with_new_work() {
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
    let (live, mut claims) = observe(master, Mode::DropDispatch).await;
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
    claims.quiet().await;
    let input = first.binding.task_id.clone();
    writer
        .call(move |s| Ok(common::success(s, "next", "finish", &first, b"42")))
        .await
        .unwrap();

    // The first dispatch was committed but never reached the Slave.
    let Event::Notice(lost) = claims.event().await else {
        panic!("expected a dispatch on the original stream")
    };
    assert_eq!(lost.key, wait.key);
    assert!(matches!(lost.outcome, Outcome::Assigned(_)));
    assert!(calls.none());
    let assigned = claims.next().await;
    assert_eq!(assigned.key, wait.key);
    assert_eq!(assigned.outcome, lost.outcome);
    let Outcome::Assigned(task) = assigned.outcome else {
        panic!()
    };
    // Two lost ClaimTask responses must replay the very same dispatch.
    for _ in 0..2 {
        claims.fetch(&wait.key, &task).await;
    }
    let first = calls.next().await;
    let ctx: serde_json::Value = serde_json::from_str(&first.request.context).unwrap();
    assert_eq!(ctx["task_id"], task.task_id);
    first.send(reply(
        br#"{"outcome":"FAILURE","reason":"consent unknown","help_request":"Approved IDs?"}"#,
    ));
    let blocked = claims.next().await;
    assert_ne!(blocked.key, assigned.key);
    let Outcome::Blocked(details) = blocked.outcome else {
        panic!()
    };
    assert_eq!(details.blockers[0].task_id, task.task_id);
    assert_eq!(details.blockers[0].reason, "consent unknown");
    claims.quiet().await;
    assert!(calls.none());

    let dependency = input.clone();
    let replacement = writer
        .call(move |s| {
            let failed = s.list_failed_tasks(common::admin("list"))?.remove(0);
            assert_eq!(
                failed.failure.help_request.as_deref(),
                Some("Approved IDs?")
            );
            s.delete_task(
                common::admin("remove"),
                &failed.task_id,
                Some(failed.node_version),
            )?;
            Ok(common::add(s, "new", br#""Use r42""#, &[&dependency]))
        })
        .await
        .unwrap();
    let Outcome::Assigned(resumed) = claims.update(&blocked.key).await.outcome else {
        panic!("expected a dispatch for the new task")
    };
    assert_eq!(resumed.task_id, replacement);
    assert_ne!(resumed.task_id, task.task_id);
    assert_ne!(resumed.lease_id, task.lease_id);
    let second = calls.next().await;
    let ctx: serde_json::Value = serde_json::from_str(&second.request.context).unwrap();
    assert_eq!(ctx["payload"], "Use r42");
    assert_eq!(ctx["inputs"][&input], 42);
    assert!(ctx.get("guidance").is_none());
    assert!(ctx["last_failure"].is_null());
    assert_eq!(ctx["task_id"], replacement);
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
async fn cancellation_interrupts_an_idle_stream_without_starting_a_worker() {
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
