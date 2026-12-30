use std::time::Duration;

use tokio::{sync::Notify, task::JoinHandle, time::Instant};
use tracing::Instrument;

use super::*;
use crate::{
    store::{MaintenanceJob, MaintenanceResult},
    writer::Writer,
};

/// Start the first review after a full period. Only timer ticks trigger reviews.
/// Cancel and join the timer before shutting down the writer.
pub fn start_maintainer<A: Agent>(
    writer: Writer,
    project: String,
    agent: A,
    period: Duration,
    shutdown: CancellationToken,
) -> JoinHandle<Result<()>> {
    start_maintainer_with_trigger(
        writer,
        project,
        agent,
        period,
        Arc::new(Notify::new()),
        shutdown,
    )
}

/// Like `start_maintainer`, also waking immediately when `trigger` is notified.
pub fn start_maintainer_with_trigger<A: Agent>(
    writer: Writer,
    project: String,
    agent: A,
    period: Duration,
    trigger: Arc<Notify>,
    shutdown: CancellationToken,
) -> JoinHandle<Result<()>> {
    let span = tracing::info_span!("maintainer",project_id=%project);
    tokio::spawn(
        async move {
            let id = project.clone();
            let start = Instant::now();
            let mut tick = next_tick(start, start, period)?;
            let _guard = writer.call(move |s| s.register_timer(&id)).await?;
            let agent = Arc::new(agent);
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return Ok(()),
                    _ = writer.closed() => return Err(WriterError::Stopped.into()),
                    _ = trigger.notified() => (),
                    _ = tokio::time::sleep_until(tick) => (),
                }
                let id = project.clone();
                // Always await the admitted command. Closing a ticket follows
                // the same path even for cancellation during the reservation.
                let job = writer.call(move |s| s.start_maintenance(&id)).await?;
                if let Some(job) = job {
                    review(
                        &writer,
                        Arc::new(job),
                        agent.clone(),
                        shutdown.child_token(),
                    )
                    .await?;
                }
                if shutdown.is_cancelled() {
                    return Ok(());
                }
                tick = next_tick(tick, Instant::now(), period)?;
            }
        }
        .instrument(span),
    )
}

// Skip all elapsed ticks in one operation. Stay anchored to the original
// cadence even when agent execution or the commit takes several periods.
fn next_tick(previous: Instant, now: Instant, period: Duration) -> Result<Instant> {
    if period.is_zero() {
        return Err(RuntimeError::InvalidPeriod);
    }
    let remainder = now.saturating_duration_since(previous).as_nanos() % period.as_nanos();
    let offset = Duration::new(
        (remainder / 1_000_000_000) as u64,
        (remainder % 1_000_000_000) as u32,
    );
    now.checked_add(period - offset)
        .ok_or(RuntimeError::InvalidPeriod)
}

async fn review<A: Agent>(
    writer: &Writer,
    job: Arc<MaintenanceJob>,
    agent: Arc<A>,
    cancel: CancellationToken,
) -> Result<()> {
    let input = job.clone();
    let invocation = invoke(
        agent,
        move || AgentRequest::maintainer(input.input()),
        cancel.clone(),
    );
    tokio::pin!(invocation);
    let response = tokio::select! {
        reply = &mut invocation => reply,
        _ = writer.closed() => {
            cancel.cancel();
            let _ = invocation.await;
            return Err(WriterError::Stopped.into());
        }
    };
    let proposal = match response {
        Ok(AgentResult::Maintainer(proposal)) => Some(proposal),
        _ if cancel.is_cancelled() => None,
        Ok(_) => {
            tracing::warn!("wrong agent result for Maintainer");
            None
        }
        Err(reason) => {
            tracing::warn!(%reason,"maintenance invocation failed");
            None
        }
    };
    let ticket = job.clone();
    let result = writer
        .call(move |s| {
            let proposal = if cancel.is_cancelled() {
                None
            } else {
                proposal.as_ref()
            };
            s.finish_maintenance(&ticket, proposal)
        })
        .await;
    if matches!(result, Err(WriterError::Store(_))) {
        // Preserve the original database error, but close the reservation if
        // the writer is still healthy and the failed transaction rolled back.
        if let Err(error) = writer.call(move |s| s.finish_maintenance(&job, None)).await {
            tracing::warn!(%error,"could not abandon maintenance review");
        }
    }
    match result? {
        MaintenanceResult::Applied { mapping } => {
            tracing::info!(added = mapping.len(), "maintenance complete")
        }
        MaintenanceResult::Discarded(reason) => {
            tracing::info!(%reason,"discarded maintenance proposal")
        }
        MaintenanceResult::Abandoned => tracing::debug!("abandoned maintenance review"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn schedule_skips_overlap_without_drifting_or_replaying_elapsed_ticks() {
        let start = Instant::now();
        let period = Duration::from_millis(100);
        for (elapsed, next) in [
            (0, 100),
            (80, 100),
            (100, 200),
            (101, 200),
            (425, 500),
            (10000, 10100),
        ] {
            assert_eq!(
                next_tick(start, start + Duration::from_millis(elapsed), period).unwrap(),
                start + Duration::from_millis(next)
            );
        }
        assert!(next_tick(start, start, Duration::ZERO).is_err());
        assert!(next_tick(start, start, Duration::MAX).is_err());
    }
}
