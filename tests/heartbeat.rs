mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/slave.rs"]
mod slave;
#[path = "common/service.rs"]
mod support;

use common::add;
use slave::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};
use swarmit::{
    access::Authority,
    slave::{Error, Lease, Remote},
    store::{LeasePolicy, Store},
    writer::WriterThread,
};
use tokio::time::{self, Instant};
use tokio_util::sync::CancellationToken;

struct Fixture {
    master: grpc::Running,
    thread: WriterThread,
    clock: Arc<AtomicI64>,
    auth: Authority,
    remote: Remote,
    lease: Lease,
    stop: CancellationToken,
}

impl Fixture {
    async fn start() -> Self {
        let clock = Arc::new(AtomicI64::new(0));
        let now = clock.clone();
        let (server, auth, _, thread) = support::setup(move || {
            let mut s = Store::open_with_clock(":memory:", LeasePolicy::default(), move || {
                now.load(Ordering::Relaxed)
            })?;
            add(&mut s, "work", b"null", &[]);
            Ok(s)
        })
        .await;
        let master = grpc::Running::start(server).await;
        let remote = remote(&master, "worker").await;
        let mut lease = take(&remote, "original").await;
        assert_eq!(lease.task.expires_at, 300_000);
        // Simulate claiming with just a second left on the local clock.
        lease.deadline = Instant::now() + Duration::from_secs(1);
        Self {
            master,
            thread,
            clock,
            auth,
            remote,
            lease,
            stop: CancellationToken::new(),
        }
    }

    async fn close(self) {
        self.master.close().await;
        self.thread.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn an_idle_worker_keeps_the_same_lease_past_the_original_expiry() {
    let f = Fixture::start().await;
    f.clock.store(200_000, Ordering::Relaxed);
    let beating = f.remote.heartbeat(&f.lease, &f.stop).unwrap();
    let signal = beating.cancellation();
    time::timeout(Duration::from_secs(5), async {
        loop {
            let current = take(&f.remote, "original").await;
            if current.task.expires_at == 500_000 {
                break;
            }
            time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(!signal.is_cancelled());
    f.clock.store(310_000, Ordering::Relaxed);
    let still_held = take(&f.remote, "reuse").await;
    assert_eq!(still_held.task.binding, f.lease.task.binding);
    beating.finish().await.unwrap();
    assert!(signal.is_cancelled());
    assert!(!f.stop.is_cancelled());
    f.close().await;
}

#[tokio::test]
async fn expiry_or_revocation_cancels_only_the_current_attempt() {
    for revoke in [false, true] {
        let f = Fixture::start().await;
        if revoke {
            f.auth.replace(br#"{"principals":[]}"#).unwrap();
        } else {
            f.clock.store(300_000, Ordering::Relaxed);
        }
        let beating = f.remote.heartbeat(&f.lease, &f.stop).unwrap();
        let signal = beating.cancellation();
        time::timeout(Duration::from_secs(4), signal.cancelled())
            .await
            .unwrap();
        let result = beating.finish().await;
        if revoke {
            assert!(
                matches!(result,Err(Error::Rpc(status)) if status.code()==tonic::Code::Unauthenticated)
            );
        } else {
            assert!(matches!(result, Err(Error::LeaseLost)));
            let another = remote(&f.master, "next").await;
            let replacement = take(&another, "new").await;
            assert_ne!(
                replacement.task.binding.lease_id,
                f.lease.task.binding.lease_id
            );
        }
        assert!(!f.stop.is_cancelled());
        f.close().await;
    }
}

#[tokio::test]
async fn shutdown_and_drop_cancel_immediately_without_background_renewals() {
    let mut f = Fixture::start().await;
    f.clock.store(200_000, Ordering::Relaxed);
    let first = f.remote.heartbeat(&f.lease, &f.stop).unwrap();
    let signal = first.cancellation();
    drop(first);
    assert!(signal.is_cancelled());
    assert!(!f.stop.is_cancelled());
    let second = f.remote.heartbeat(&f.lease, &f.stop).unwrap();
    let signal = second.cancellation();
    f.stop.cancel();
    assert!(signal.is_cancelled());
    second.finish().await.unwrap();
    assert!(matches!(
        f.remote.heartbeat(&f.lease, &f.stop),
        Err(Error::Cancelled)
    ));
    time::sleep(Duration::from_millis(350)).await;
    assert_eq!(take(&f.remote, "original").await.task.expires_at, 300_000);
    f.lease.deadline = Instant::now();
    assert!(matches!(
        f.remote.heartbeat(&f.lease, &CancellationToken::new()),
        Err(Error::LeaseLost)
    ));
    f.close().await;
}
