//! Async handle to the single owner of SQLite and the scheduling indexes.
//! Only short synchronous state operations belong on this thread. Agents
//! and attachment streams run outside it using owned tickets and handles.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};

use thiserror::Error;
use tokio::sync::{mpsc, oneshot};

use crate::store::{self, Store};

const CAPACITY: usize = 128;

#[derive(Debug, Error)]
pub enum WriterError {
    #[error(transparent)]
    Store(#[from] store::Error),
    #[error("could not start project writer: {0}")]
    Spawn(#[source] std::io::Error),
    #[error("the project writer stopped before replying")]
    Stopped,
    #[error("the project writer panicked")]
    Panicked,
}

type Result<T> = std::result::Result<T, WriterError>;

enum Command {
    Run(Box<dyn FnOnce(&mut Store) + Send>),
    Shutdown,
}

#[derive(Clone)]
pub struct Writer {
    sender: mpsc::Sender<Command>,
    closing: Arc<AtomicBool>,
}

#[must_use = "call shutdown to drain queued writes and join the writer"]
pub struct WriterThread {
    sender: mpsc::WeakSender<Command>,
    closing: Arc<AtomicBool>,
    thread: thread::JoinHandle<()>,
}

impl Writer {
    /// Run recovery, including attachment verification, on the dedicated
    /// thread before returning a handle that can accept claims.
    ///
    /// Await startup before handling shutdown signals. Cancelling this
    /// future discards the unopened queue, but cannot interrupt synchronous
    /// recovery already in progress. Its locks are released when open returns.
    pub async fn start(
        open: impl FnOnce() -> store::Result<Store> + Send + 'static,
    ) -> Result<(Self, WriterThread)> {
        let (sender, mut queue) = mpsc::channel(CAPACITY);
        let (ready, started) = oneshot::channel();
        let thread = thread::Builder::new()
            .name("swarmit-writer".into())
            .spawn(move || {
                if ready.is_closed() {
                    return;
                }
                let mut store = match open() {
                    Ok(store) => store,
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                if ready.send(Ok(())).is_err() {
                    return;
                }
                while let Some(command) = queue.blocking_recv() {
                    match command {
                        Command::Run(operation) => operation(&mut store),
                        // Finish everything admitted before closing, including
                        // sends racing shutdown. Reject all later submissions.
                        Command::Shutdown => queue.close(),
                    }
                }
            })
            .map_err(WriterError::Spawn)?;
        let closing = Arc::new(AtomicBool::new(false));
        let owner = WriterThread {
            sender: sender.downgrade(),
            closing: closing.clone(),
            thread,
        };
        match started.await {
            Ok(Ok(())) => Ok((Self { sender, closing }, owner)),
            failed => {
                owner.shutdown().await?;
                Err(match failed {
                    Ok(Err(error)) => error.into(),
                    _ => WriterError::Stopped,
                })
            }
        }
    }

    /// A cancelled send cannot enqueue work. After admission a lost receiver
    /// must not cancel a transaction, since the caller may replay its ID.
    /// Only use a cancellable caller for replayable or disposable results.
    /// A scheduler must own the entire reservation through finalization of
    /// a Planner or Maintainer job, including during graceful shutdown.
    pub async fn call<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Store) -> store::Result<T> + Send + 'static,
    ) -> Result<T> {
        if self.closing.load(Ordering::Acquire) {
            return Err(WriterError::Stopped);
        }
        let permit = self
            .sender
            .reserve()
            .await
            .map_err(|_| WriterError::Stopped)?;
        // A caller waiting for capacity has not yet been admitted.
        if self.closing.load(Ordering::Acquire) {
            return Err(WriterError::Stopped);
        }
        let (reply, result) = oneshot::channel();
        let span = tracing::Span::current();
        permit.send(Command::Run(Box::new(move |store| {
            let _entered = span.enter();
            let _ = reply.send(operation(store));
        })));
        Ok(result.await.map_err(|_| WriterError::Stopped)??)
    }

    /// The Master can stop serving if the state owner exits unexpectedly.
    pub async fn closed(&self) {
        self.sender.closed().await;
    }
}

impl WriterThread {
    /// Wait for the database to close without blocking a Tokio worker. Also
    /// works after every Writer handle was dropped, or after a thread panic.
    pub async fn shutdown(self) -> Result<()> {
        self.closing.store(true, Ordering::Release);
        // Hand off *both* steps before the first await. A cancelled shutdown
        // waiter cannot strand the writer while the queue is full.
        tokio::task::spawn_blocking(move || {
            if let Some(sender) = self.sender.upgrade() {
                let _ = sender.blocking_send(Command::Shutdown);
            }
            self.thread.join()
        })
        .await
        .map_err(|_| WriterError::Stopped)?
        .map_err(|_| WriterError::Panicked)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use tokio::time::timeout;

    #[tokio::test]
    async fn cancelled_shutdown_still_drains_a_full_queue_with_surviving_handles() {
        let limit = Duration::from_secs(5);
        let (writer, guard) = Writer::start(|| Store::open(":memory:")).await.unwrap();
        let (started, running) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let handle = writer.clone();
        let first = tokio::spawn(async move {
            handle
                .call(move |_| {
                    started.send(()).unwrap();
                    wait.recv_timeout(limit).unwrap();
                    Ok(())
                })
                .await
        });
        running.await.unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        for _ in 0..CAPACITY {
            let counter = count.clone();
            writer
                .sender
                .try_send(Command::Run(Box::new(move |_| {
                    counter.fetch_add(1, Ordering::SeqCst);
                })))
                .unwrap();
        }
        let outside = count.clone();
        let rejected = writer.call(move |_| {
            outside.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        assert!(timeout(Duration::from_millis(10), rejected).await.is_err());
        assert!(
            timeout(Duration::from_millis(10), guard.shutdown())
                .await
                .is_err()
        );
        assert!(matches!(
            timeout(Duration::from_secs(1), writer.call(|_| Ok(()))).await,
            Ok(Err(WriterError::Stopped))
        ));
        release.send(()).unwrap();
        first.await.unwrap().unwrap();
        timeout(limit, writer.closed()).await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst), CAPACITY);
    }
}
