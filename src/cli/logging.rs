//! Never park the scheduler, a heartbeat or the shutdown handler behind
//! a slow log consumer. Committed failure records remain authoritative.
use std::{
    io::{self, Write},
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use anyhow::{Context, Result};
use tracing_subscriber::{filter, layer::SubscriberExt, util::SubscriberInitExt};

pub fn run(command: impl Future<Output = Result<()>>) -> Result<ExitCode> {
    run_with_completion(command, std::convert::identity)
}

/// Finalize process resources after Tokio has dropped the remaining tasks
/// but while the nonblocking diagnostic queue is still available.
pub fn run_with_completion<T>(
    command: impl Future<Output = T>,
    complete: impl FnOnce(T) -> Result<()>,
) -> Result<ExitCode> {
    let runtime = tokio::runtime::Runtime::new()?;
    let (logs, finished) = start(io::stderr())?;
    let sender = logs.sender.clone();
    tracing_subscriber::registry()
        .with(filter::filter_fn(|m| {
            m.target().starts_with("swarmit::") && m.level() <= &tracing::Level::INFO
        }))
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(move || logs.clone()),
        )
        .try_init()
        .context("cannot initialize logging")?;

    let result = runtime.block_on(command);
    drop(runtime);
    // Even the final diagnostic must use the queue. A direct eprintln
    // could block forever on stderr's lock if the pipe is already full.
    let code = match complete(result) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!("{error:#}");
            ExitCode::FAILURE
        }
    };
    let _ = sender.send(None);
    let _ = finished.recv_timeout(Duration::from_millis(500));
    Ok(code)
}

const OVERHEAD: usize = 128;
const CAPACITY: usize = 4 * 1024 * 1024;

#[derive(Clone)]
struct Queue {
    sender: mpsc::Sender<Option<Vec<u8>>>,
    pending: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
}

impl Write for Queue {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // Reserve before copying. Charge for the channel entry too. A
        // single large blocker report may use an otherwise empty queue.
        let cost = bytes.len() + OVERHEAD;
        if self
            .pending
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n == 0 || cost <= CAPACITY.saturating_sub(n)).then(|| n + cost)
            })
            .is_err()
        {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        } else if self.sender.send(Some(bytes.to_vec())).is_err() {
            self.pending.fetch_sub(cost, Ordering::Relaxed);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn start(mut output: impl Write + Send + 'static) -> io::Result<(Queue, mpsc::Receiver<()>)> {
    let (sender, events) = mpsc::channel();
    let (done, finished) = mpsc::channel();
    let pending = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let queue = Queue {
        sender,
        pending: pending.clone(),
        dropped: dropped.clone(),
    };
    thread::Builder::new()
        .name("swarmit-logs".into())
        .spawn(move || {
            while let Ok(event) = events.recv() {
                if let Some(line) = &event {
                    let _ = output.write_all(line);
                    pending.fetch_sub(line.len() + OVERHEAD, Ordering::Relaxed);
                }
                // Check on shutdown too. A producer can finish accounting
                // for a rejected event after the queue has drained.
                let count = dropped.swap(0, Ordering::Relaxed);
                if count > 0 {
                    let warning = serde_json::json!({
                        "level":"WARN",
                        "fields":{"message":"dropped log events","count":count}
                    });
                    let _ = writeln!(output, "{warning}");
                }
                if event.is_none() {
                    break;
                }
            }
            let _ = output.flush();
            let _ = done.send(());
        })?;
    Ok((queue, finished))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shutdown_accounts_for_late_drops_even_with_no_event_left() {
        let (queue, done) = start(io::sink()).unwrap();
        queue.dropped.store(1, Ordering::Relaxed);
        queue.sender.send(None).unwrap();
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(queue.dropped.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_stalled_writer_bounds_the_queue_and_reports_dropped_events() {
        struct Gated {
            gate: mpsc::Receiver<()>,
            seen: mpsc::Sender<Vec<u8>>,
        }
        impl Write for Gated {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                self.gate.recv().unwrap();
                self.seen.send(buf.to_vec()).unwrap();
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let (open, gate) = mpsc::channel();
        let (seen, read) = mpsc::channel();
        let (mut queue, done) = start(Gated { gate, seen }).unwrap();
        queue.write_all(&vec![b'a'; CAPACITY - OVERHEAD]).unwrap();
        queue.write_all(b"dropped").unwrap();
        assert_eq!(queue.pending.load(Ordering::Relaxed), CAPACITY);
        assert_eq!(queue.dropped.load(Ordering::Relaxed), 1);
        queue.sender.send(None).unwrap();
        for _ in 0..16 {
            let _ = open.send(());
        }
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(queue.pending.load(Ordering::Relaxed), 0);
        assert_eq!(read.recv().unwrap().len(), CAPACITY - OVERHEAD);
        let diagnostic: serde_json::Value =
            serde_json::from_slice(&read.into_iter().flatten().collect::<Vec<_>>()).unwrap();
        assert_eq!(diagnostic["fields"]["count"], 1);
    }
}
