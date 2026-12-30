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
    fs,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use swarmit::{
    agent::{AgentResult, AgentRole},
    rpc::{DeliverTaskRequest, DeliverTaskResponse},
    schedule::Status,
    service::Master,
    slave::{Error, Runner},
    store::{Claim, Store},
};
use tokio::time::{self, Instant};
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

fn work() -> swarmit::store::Result<Store> {
    let mut s = Store::open(":memory:")?;
    common::add(&mut s, "work", b"null", &[]);
    Ok(s)
}

#[tokio::test]
async fn a_timeout_and_a_rejected_split_use_one_attempt_each_then_help_stops_retries() {
    let (master, _, writer, thread) = support::setup(|| {
        let mut s = Store::open_with_clock(
            ":memory:",
            swarmit::store::LeasePolicy {
                duration_ms: 300_000,
                max_attempts: 4,
            },
            || 0,
        )?;
        common::add(&mut s, "work", b"null", &[]);
        Ok(s)
    })
    .await;
    let live = grpc::Running::start(master).await;
    let remote = slave::remote(&live, "worker").await;
    let scratch = tempfile::tempdir().unwrap();
    let (agent, mut calls) = agent::agent();
    let runner = Runner::new(remote.clone(), agent, scratch.path(), None);
    let stop = CancellationToken::new();

    let first = slave::take(&remote, "first").await;
    let (result, ()) = tokio::join!(runner.run_attempt(first, &stop), async {
        calls.next().await.fail()
    });
    assert_eq!(result.unwrap().status, Status::Pending);
    let second = slave::take(&remote, "second").await;
    let error = second.task.last_failure.as_ref().unwrap();
    assert_eq!(error.reason, "Worker timed out");
    assert_eq!(error.help_request, None);

    let (result, ()) = tokio::join!(runner.run_attempt(second, &stop), async {
        calls.next().await.send(reply(
            br#"{"outcome":"SPLIT","tasks":[{"id":"loop","depends_on":["loop"],"payload":null}]}"#,
        ));
    });
    assert_eq!(result.unwrap().status, Status::Pending);
    let third = slave::take(&remote, "third").await;
    let error = third.task.last_failure.as_ref().unwrap();
    assert!(error.reason.contains("CYCLE"));
    assert_eq!(error.help_request, None);
    let (result, ()) = tokio::join!(runner.run_attempt(third, &stop), async {
        calls.next().await.send(reply(br#"{"outcome":"FAILURE","reason":"needs consent","help_request":"Which IDs are approved?"}"#));
    });
    assert_eq!(result.unwrap().status, Status::Failed);
    let failed = writer
        .call(|s| s.list_failed_tasks(common::admin("list")))
        .await
        .unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].attempts_used, 3);
    assert_eq!(failed[0].attempts_allowed, 4);
    assert_eq!(failed[0].failure.reason, "needs consent");
    assert_eq!(
        failed[0].failure.help_request.as_deref(),
        Some("Which IDs are approved?")
    );
    assert!(calls.none());
    assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 0);
    assert!(!stop.is_cancelled());
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_and_revocation_stop_execution_without_reporting_failures() {
    for revoke in [false, true] {
        let (master, auth, _, thread) = support::setup(work).await;
        let live = grpc::Running::start(master).await;
        let remote = slave::remote(&live, "worker").await;
        let scratch = tempfile::tempdir().unwrap();
        let (agent, mut calls) = agent::agent();
        let runner = Runner::new(remote.clone(), agent, scratch.path(), None);
        let stop = CancellationToken::new();
        let mut lease = slave::take(&remote, "first").await;
        let binding = lease.task.binding.clone();
        lease.deadline = Instant::now() + Duration::from_secs(2);
        time::timeout(Duration::from_secs(6), async {
            let (result, ()) = tokio::join!(runner.run_attempt(lease, &stop), async {
                let call = calls.next().await;
                if revoke {
                    auth.replace(br#"{"principals":[]}"#).unwrap();
                } else {
                    stop.cancel();
                }
                call.cancel.cancelled().await;
            });
            if revoke {
                assert!(
                    matches!(result,Err(Error::Rpc(s)) if s.code()==tonic::Code::Unauthenticated)
                );
                auth.replace(&support::config("admin")).unwrap();
            } else {
                assert!(matches!(result, Err(Error::Cancelled)));
            }
        })
        .await
        .unwrap();
        assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 0);
        assert_eq!(slave::take(&remote, "reuse").await.task.binding, binding);
        live.close().await;
        thread.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn expiry_while_working_stops_the_agent_and_preserves_the_new_lease() {
    let clock = common::Clock::default();
    let db_time = clock.clone();
    let (master, _, _, thread) = support::setup(move || {
        let mut s = db_time.open(":memory:");
        common::add(&mut s, "work", b"null", &[]);
        Ok(s)
    })
    .await;
    let live = grpc::Running::start(master).await;
    let remote = slave::remote(&live, "worker").await;
    let next = slave::remote(&live, "next").await;
    let scratch = tempfile::tempdir().unwrap();
    let (agent, mut calls) = agent::agent();
    let runner = Runner::new(remote.clone(), agent, scratch.path(), None);
    let mut first = slave::take(&remote, "first").await;
    first.deadline = Instant::now() + Duration::from_secs(2);
    let stop = CancellationToken::new();
    let (result, replaced) = time::timeout(Duration::from_secs(6), async {
        tokio::join!(runner.run_attempt(first, &stop), async {
            let call = calls.next().await;
            clock.set(100);
            let current = slave::take(&next, "second").await.task;
            call.cancel.cancelled().await;
            current
        })
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::LeaseLost)));
    assert!(!stop.is_cancelled());
    assert_eq!(slave::take(&next, "check").await.task, replaced);
    assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 0);
    live.close().await;
    thread.shutdown().await.unwrap();
}

// Drop acknowledgements *after* the real Master has committed. Force
// renewal to observe the closed lease before allowing any receipt through.
#[derive(Clone)]
struct LoseReplies {
    master: Master,
    revoke: Option<swarmit::access::Authority>,
    drop_count: usize,
    seen: Arc<Mutex<Vec<(DeliverTaskRequest, DeliverTaskResponse)>>>,
    renewal: CancellationToken,
    committed: CancellationToken,
    waiting_again: CancellationToken,
    resume: CancellationToken,
    release: CancellationToken,
}

impl NamedService for LoseReplies {
    const NAME: &'static str = "swarmit.v1.MasterService";
}

impl Service<http::Request<Body>> for LoseReplies {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let proxy = self.clone();
        Box::pin(async move {
            if request.uri().path().ends_with("/DeliverTask") {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                return Ok(grpc.unary(proxy, request).await);
            }
            let next_wait =
                request.uri().path().ends_with("/WaitForTask") && proxy.committed.is_cancelled();
            let renew = request.uri().path().ends_with("/RenewLease");
            if renew {
                proxy.committed.cancelled().await;
            }
            let response = proxy.master.grpc_service().call(request).await?;
            if next_wait {
                proxy.waiting_again.cancel();
            }
            if renew
                && response
                    .headers()
                    .get("grpc-status")
                    .is_some_and(|s| s != "0")
            {
                proxy.renewal.cancel();
            }
            Ok(response)
        })
    }
}

impl UnaryService<DeliverTaskRequest> for LoseReplies {
    type Response = DeliverTaskResponse;
    type Future = BoxFuture<Response<Self::Response>, tonic::Status>;
    fn call(&mut self, request: Request<DeliverTaskRequest>) -> Self::Future {
        let proxy = self.clone();
        Box::pin(async move {
            let body = request.get_ref().clone();
            let receipt = proxy.master.deliver_task(request).await?;
            let count = {
                let mut seen = proxy.seen.lock().unwrap();
                seen.push((body, receipt.get_ref().clone()));
                seen.len()
            };
            if count == 1 {
                if let Some(auth) = &proxy.revoke {
                    auth.replace(br#"{"principals":[]}"#).unwrap();
                }
                proxy.committed.cancel();
                // Stalled until after run_attempt returns. Only a new
                // transmission can recover this acknowledgement.
                proxy.release.cancelled().await;
                return Err(tonic::Status::unavailable("first reply lost"));
            }
            if !proxy.resume.is_cancelled() || count <= proxy.drop_count {
                return Err(tonic::Status::unavailable("lost reply"));
            }
            proxy.renewal.cancelled().await;
            Ok(receipt)
        })
    }
}

#[tokio::test]
async fn lost_delivery_replies_replay_one_result_even_when_renewal_loses_the_lease() {
    lost_replies(Fault::Brief).await;
}

#[tokio::test]
async fn prolonged_outage_preserves_the_unconfirmed_request_for_later_replay() {
    lost_replies(Fault::Prolonged).await;
}

#[tokio::test]
async fn shutdown_during_delivery_does_not_send_a_second_request() {
    lost_replies(Fault::Shutdown).await;
}

#[tokio::test]
async fn revocation_after_commit_preserves_the_request_but_stops_automatic_replay() {
    lost_replies(Fault::Revoked).await;
}

#[tokio::test]
async fn a_cycle_resolves_the_unconfirmed_submission_before_waiting_for_work() {
    lost_replies(Fault::Cycle).await;
}

#[derive(PartialEq)]
enum Fault {
    Brief,
    Prolonged,
    Shutdown,
    Revoked,
    Cycle,
}

async fn lost_replies(fault: Fault) {
    let (master, auth, _, thread) = support::setup(|| {
        let mut s = Store::open_with_clock(
            ":memory:",
            swarmit::store::LeasePolicy {
                duration_ms: 3000,
                max_attempts: 3,
            },
            || 0,
        )?;
        common::add(&mut s, "work", b"null", &[]);
        Ok(s)
    })
    .await;
    let proxy = LoseReplies {
        master,
        revoke: (fault == Fault::Revoked).then(|| auth.clone()),
        drop_count: match fault {
            Fault::Cycle => 4,
            Fault::Revoked => 1,
            _ => 3,
        },
        seen: Default::default(),
        renewal: CancellationToken::new(),
        committed: CancellationToken::new(),
        waiting_again: CancellationToken::new(),
        resume: CancellationToken::new(),
        release: CancellationToken::new(),
    };
    if fault != Fault::Prolonged {
        proxy.resume.cancel();
    }
    let live = grpc::Running::launch(|listener, stop| {
        tonic::transport::Server::builder()
            .layer(axum::Extension(crate::support::credential("worker")))
            .add_service(proxy.clone())
            .serve_with_incoming_shutdown(
                tonic::transport::server::TcpIncoming::from(listener),
                stop.cancelled_owned(),
            )
    })
    .await;
    let remote = slave::remote(&live, "worker").await;
    let scratch = tempfile::tempdir().unwrap();
    let (agent, mut calls) = agent::agent();
    let runner = Runner::new(remote.clone(), agent, scratch.path(), None);
    let stop = CancellationToken::new();
    if fault == Fault::Cycle {
        time::timeout(Duration::from_secs(9), async {
            let (result, ()) = tokio::join!(runner.run(&stop), async {
                calls
                    .next()
                    .await
                    .send(reply(br#"{"outcome":"SUCCESS","outputs":null}"#));
                proxy.waiting_again.cancelled().await;
                stop.cancel();
            });
            assert!(matches!(result, Err(Error::Cancelled)));
        })
        .await
        .unwrap();
        proxy.release.cancel();
        assert!(calls.none());
        {
            let seen = proxy.seen.lock().unwrap();
            // The first request stalled. All three exchanges of the
            // heartbeat's final lookup also failed before the cycle retried.
            assert_eq!(seen.len(), 5);
            assert!(seen.iter().all(|pair| pair == &seen[0]));
        }
        live.close().await;
        thread.shutdown().await.unwrap();
        return;
    }
    let lease = slave::take(&remote, "claim").await;
    let result = time::timeout(Duration::from_secs(9), async {
        tokio::join!(runner.run_attempt(lease, &stop), async {
            calls.next().await.send(reply(
                br#"{"outcome":"SUCCESS","outputs":9007199254740993}"#,
            ));
            if fault == Fault::Shutdown {
                proxy.committed.cancelled().await;
                stop.cancel();
            }
        })
        .0
    })
    .await
    .unwrap();
    proxy.release.cancel();
    if fault == Fault::Shutdown {
        assert!(
            matches!(result,Err(Error::Unconfirmed{cause,..}) if matches!(*cause,Error::Cancelled))
        );
        assert_eq!(proxy.seen.lock().unwrap().len(), 1);
        assert!(matches!(
            remote.claim("end").await.unwrap(),
            Claim::Complete
        ));
        live.close().await;
        thread.shutdown().await.unwrap();
        return;
    }
    let result = if matches!(fault, Fault::Prolonged | Fault::Revoked) {
        let error = result.unwrap_err();
        assert!(!format!("{error:?}").contains("9007199254740993"));
        let Error::Unconfirmed { submission, cause } = error else {
            panic!("expected unconfirmed delivery, got {error}");
        };
        if fault == Fault::Revoked {
            assert!(matches!(*cause,Error::Rpc(s) if s.code()==tonic::Code::Unauthenticated));
            auth.replace(&support::config("admin")).unwrap();
        } else {
            assert!(matches!(*cause,Error::Rpc(s) if swarmit::service::retryable(&s)));
        }
        assert_eq!(
            submission.request_id(),
            proxy.seen.lock().unwrap()[0].0.request_id
        );
        proxy.resume.cancel();
        submission.send().await.unwrap()
    } else {
        result.unwrap()
    };
    assert_eq!(result.status, Status::Done);
    assert!(proxy.renewal.is_cancelled());
    assert!(calls.none());
    assert!(!stop.is_cancelled());
    {
        let seen = proxy.seen.lock().unwrap();
        assert!(seen.len() >= if fault == Fault::Revoked { 2 } else { 4 });
        assert!(seen.iter().all(|pair| pair == &seen[0]));
        assert_eq!(
            seen[0].0.outputs.as_deref(),
            Some(b"9007199254740993".as_slice())
        );
        assert_eq!(seen[0].1.delivery_id, result.delivery_id);
    }
    assert!(matches!(
        remote.claim("end").await.unwrap(),
        Claim::Complete
    ));
    live.close().await;
    thread.shutdown().await.unwrap();
}
