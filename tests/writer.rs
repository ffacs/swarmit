mod common;

use common::*;
use std::{collections::HashSet, sync::mpsc, thread, time::Duration};
use swarmit::{
    store::*,
    writer::{Writer, WriterError},
};
use tokio::{sync::oneshot, task::JoinSet};

const LIMIT: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "current_thread")]
async fn recovery_and_writes_do_not_occupy_the_tokio_thread() {
    let runtime = thread::current().id();
    let (started, opening) = oneshot::channel();
    let (allow, gate) = mpsc::channel();
    let start = tokio::spawn(Writer::start(move || {
        started.send(thread::current().id()).unwrap();
        gate.recv_timeout(LIMIT)
            .expect("runtime can resume while the database opens");
        Store::open(":memory:")
    }));
    let owner = opening.await.unwrap();
    assert_ne!(owner, runtime);
    allow.send(()).unwrap();
    let (writer, guard) = start.await.unwrap().unwrap();
    let (started, running) = oneshot::channel();
    let (allow, gate) = mpsc::channel();
    let handle = writer.clone();
    let first = tokio::spawn(async move {
        handle
            .call(move |s| {
                started.send(thread::current().id()).unwrap();
                gate.recv_timeout(LIMIT)
                    .expect("runtime progresses while writer is occupied");
                Ok(add(s, "first", b"1", &[]))
            })
            .await
    });
    assert_eq!(running.await.unwrap(), owner);
    let mut second = Box::pin(writer.call(|s| s.project_status(admin("after"))));
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut second)
            .await
            .is_err()
    );
    allow.send(()).unwrap();
    let id = first.await.unwrap().unwrap();
    assert_eq!(second.await.unwrap().tasks[0].task_id, id);
    guard.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn competing_slaves_and_duplicate_request_ids_are_serialized() {
    let (writer, guard) = Writer::start(|| Store::open(":memory:")).await.unwrap();
    let roots: HashSet<_> = writer
        .call(|s| {
            Ok((0..64)
                .map(|i| add(s, &format!("add-{i}"), b"true", &[]))
                .collect())
        })
        .await
        .unwrap();
    let mut calls = JoinSet::new();
    for index in 0..256 {
        let sender = writer.clone();
        calls.spawn(async move {
            let who = index % 64;
            let reply = sender
                .call(move |s| s.claim_task(slave(&format!("s{who}"), "claim")))
                .await
                .unwrap();
            let Claim::Assigned(a) = reply else { panic!() };
            (who, a.binding)
        });
    }
    let mut assignments = std::collections::HashMap::new();
    while let Some(result) = calls.join_next().await {
        let (who, binding) = result.unwrap();
        if let Some(previous) = assignments.insert(who, binding.clone()) {
            assert_eq!(previous, binding);
        }
    }
    assert_eq!(assignments.len(), 64);
    assert_eq!(
        assignments
            .into_values()
            .map(|b| b.task_id)
            .collect::<HashSet<_>>(),
        roots
    );
    guard.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_lost_reply_does_not_cancel_an_accepted_write_or_reapply_it_on_restart() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("state.db");
    let path = file.clone();
    let (writer, guard) = Writer::start(move || Store::open(path)).await.unwrap();
    let (started, admitted) = oneshot::channel();
    let (resume, gate) = mpsc::channel();
    let sender = writer.clone();
    let request = tokio::spawn(async move {
        sender
            .call(move |s| {
                started.send(()).unwrap();
                gate.recv_timeout(LIMIT).unwrap();
                Ok(add(s, "create", b"true", &[]))
            })
            .await
    });
    admitted.await.unwrap();
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    resume.send(()).unwrap();
    guard.shutdown().await.unwrap();
    writer.closed().await;
    assert!(matches!(
        writer.call(|_| Ok(())).await,
        Err(WriterError::Stopped)
    ));
    let mut restored = Store::open(file).unwrap();
    let before = restored.project_status(admin("state")).unwrap();
    assert_eq!(before.tasks.len(), 1);
    let replay = add(&mut restored, "create", b"true", &[]);
    assert_eq!(replay, before.tasks[0].task_id);
    assert_eq!(
        restored.project_status(admin("after")).unwrap().tasks,
        before.tasks
    );
}

#[tokio::test]
async fn startup_and_operation_errors_are_propagated_and_a_panicked_writer_stops() {
    assert!(matches!(
        Writer::start(|| Err(Error::InconsistentStorage)).await,
        Err(WriterError::Store(Error::InconsistentStorage))
    ));
    let (writer, guard) = Writer::start(|| Store::open(":memory:")).await.unwrap();
    assert!(matches!(
        writer
            .call(|s| s.add_task(
                admin("bad"),
                &NewTask {
                    payload: vec![],
                    scope: vec![],
                    depends_on: vec![]
                }
            ))
            .await,
        Err(WriterError::Store(Error::Rejected(
            Rejection::InvalidPayload
        )))
    ));
    writer
        .call(|s| Ok(add(s, "ok", b"null", &[])))
        .await
        .unwrap();
    assert!(matches!(
        writer.call::<()>(|_| panic!("simulated panic")).await,
        Err(WriterError::Stopped)
    ));
    writer.closed().await;
    assert!(matches!(guard.shutdown().await, Err(WriterError::Panicked)));
}

#[tokio::test]
async fn queued_operations_drain_before_shutdown_even_with_open_senders() {
    let (writer, guard) = Writer::start(|| Store::open(":memory:")).await.unwrap();
    let (started, running) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    let sender = writer.clone();
    let first = tokio::spawn(async move {
        sender
            .call(move |_| {
                started.send(()).unwrap();
                wait.recv_timeout(LIMIT).unwrap();
                Ok(())
            })
            .await
    });
    running.await.unwrap();
    let mut queued = Box::pin(writer.call(|s| Ok(add(s, "queued", b"true", &[]))));
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut queued)
            .await
            .is_err()
    );
    let mut shutting_down = Box::pin(guard.shutdown());
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut shutting_down)
            .await
            .is_err()
    );
    assert!(matches!(
        writer.call(|_| Ok(())).await,
        Err(WriterError::Stopped)
    ));
    release.send(()).unwrap();
    first.await.unwrap().unwrap();
    assert!(!queued.await.unwrap().is_empty());
    tokio::time::timeout(LIMIT, shutting_down)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        writer.call(|_| Ok(())).await,
        Err(WriterError::Stopped)
    ));
}

#[tokio::test]
async fn cancelling_start_discards_the_store_as_soon_as_sync_recovery_returns() {
    struct Witness(Option<oneshot::Sender<()>>);
    impl Drop for Witness {
        fn drop(&mut self) {
            let _ = self.0.take().unwrap().send(());
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("db");
    let path = file.clone();
    let (released, closed) = oneshot::channel();
    let (signal, opened) = oneshot::channel();
    let (release, gate) = mpsc::channel();
    let start = tokio::spawn(Writer::start(move || {
        let witness = Witness(Some(released));
        let store = Store::open_with_clock(path, LeasePolicy::default(), move || {
            let _ = &witness;
            1
        })?;
        signal.send(()).unwrap();
        gate.recv_timeout(LIMIT).unwrap();
        Ok(store)
    }));
    opened.await.unwrap();
    start.abort();
    assert!(matches!(start.await,Err(e) if e.is_cancelled()));
    release.send(()).unwrap();
    tokio::time::timeout(LIMIT, closed).await.unwrap().unwrap();
    let (writer, guard) = Writer::start(move || Store::open(file)).await.unwrap();
    drop(writer);
    guard.shutdown().await.unwrap();
}

#[tokio::test]
async fn startup_panics_and_queued_requests_observe_thread_failure() {
    assert!(matches!(
        Writer::start(|| panic!("startup error")).await,
        Err(WriterError::Panicked)
    ));
    let (writer, guard) = Writer::start(|| Store::open(":memory:")).await.unwrap();
    let (started, running) = oneshot::channel();
    let (release, gate) = mpsc::channel();
    let sender = writer.clone();
    let first = tokio::spawn(async move {
        sender
            .call::<()>(move |_| {
                started.send(()).unwrap();
                gate.recv_timeout(LIMIT).unwrap();
                panic!("writer failure")
            })
            .await
    });
    running.await.unwrap();
    let mut queued = Box::pin(writer.call(|_| Ok(())));
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut queued)
            .await
            .is_err()
    );
    release.send(()).unwrap();
    assert!(matches!(first.await.unwrap(), Err(WriterError::Stopped)));
    assert!(matches!(queued.await, Err(WriterError::Stopped)));
    assert!(matches!(guard.shutdown().await, Err(WriterError::Panicked)));
}
