use super::*;
use std::time::Duration;
use tokio::{
    sync::watch,
    task::{JoinHandle, JoinSet},
};
use tracing::Instrument;

use crate::{
    store::{PlanFailure, PlanningJob, PlanningResult},
    writer::Writer,
};

// Limit the number of graph copies and agent processes held per project.
const MAX_IN_FLIGHT: usize = 4;

/// Drain eligible versions on startup, after committed edits, after manual
/// retries and at the next saved backoff deadline. Stop via the token and
/// await the returned handle before closing the writer.
pub fn start_planner<A: Agent>(
    writer: Writer,
    project: String,
    agent: A,
    shutdown: CancellationToken,
) -> JoinHandle<Result<()>> {
    let span = tracing::info_span!("planner", project_id=%project);
    tokio::spawn(
        async move {
            let stop = shutdown.child_token();
            let mut jobs = JoinSet::new();
            let mut result = drive(&writer, project, Arc::new(agent), &stop, &mut jobs).await;
            stop.cancel();
            while let Some(joined) = jobs.join_next().await {
                let finished = joined.map_err(RuntimeError::from).and_then(|x| x);
                result = result.and(finished);
            }
            result
        }
        .instrument(span),
    )
}

async fn drive<A: Agent>(
    writer: &Writer,
    project: String,
    agent: Arc<A>,
    stop: &CancellationToken,
    jobs: &mut JoinSet<Result<()>>,
) -> Result<()> {
    let id = project.clone();
    let mut events = writer.call(move |store| store.planning_events(&id)).await?;
    while !stop.is_cancelled() {
        let mut wait = None;
        if jobs.len() < MAX_IN_FLIGHT {
            let id = project.clone();
            // Do not select against cancellation here. Once admitted, a
            // reservation can commit even if its receiver goes away.
            let (ticket, delay) = writer
                .call(move |store| {
                    let ticket = store.start_planning(&id)?;
                    let delay = if ticket.is_none() {
                        store.planning_wait(&id)?
                    } else {
                        None
                    };
                    Ok((ticket, delay))
                })
                .await?;
            if let Some(ticket) = ticket {
                let span = tracing::info_span!("plan",requirement_id=%ticket.input().requirement_id,version=ticket.input().version);
                jobs.spawn(
                    run_one(
                        writer.clone(),
                        Arc::new(ticket),
                        agent.clone(),
                        events.clone(),
                        stop.child_token(),
                    )
                    .instrument(span),
                );
                continue;
            }
            wait = delay;
        }
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            Some(result) = jobs.join_next(), if !jobs.is_empty() => result??,
            result = events.changed() => result.map_err(|_|WriterError::Stopped)?,
            _ = sleep_until_due(wait) => (),
        }
    }
    Ok(())
}

async fn sleep_until_due(delay: Option<Duration>) {
    match delay {
        Some(delay) => tokio::time::sleep(delay).await,
        None => std::future::pending().await,
    }
}

async fn run_one<A: Agent>(
    writer: Writer,
    job: Arc<PlanningJob>,
    agent: Arc<A>,
    mut events: watch::Receiver<()>,
    cancel: CancellationToken,
) -> Result<()> {
    let result = execute(&writer, job.clone(), agent, &mut events, cancel).await;
    if matches!(result, Err(RuntimeError::Writer(WriterError::Store(_)))) {
        // An adoption or freshness check may have failed while the writer
        // remains usable. Preserve the original error and try to release
        // the reservation. Recovery also handles a persistent outage.
        if let Err(error) = writer.call(move |s| s.interrupt_planning(&job)).await {
            tracing::warn!(%error, "could not release planning reservation");
        }
    }
    result
}

async fn execute<A: Agent>(
    writer: &Writer,
    job: Arc<PlanningJob>,
    agent: Arc<A>,
    events: &mut watch::Receiver<()>,
    cancel: CancellationToken,
) -> Result<()> {
    if cancel.is_cancelled() {
        return Ok(writer.call(move |s| s.interrupt_planning(&job)).await?);
    }
    let input = job.clone();
    let work = invoke(
        agent,
        move || AgentRequest::planner(input.input()),
        cancel.clone(),
    );
    tokio::pin!(work);
    let response = loop {
        tokio::select! {
            biased;
            reply = &mut work => break reply,
            changed = events.changed(), if !cancel.is_cancelled() => {
                let current = job.clone();
                let check = if changed.is_err() {
                    Err(WriterError::Stopped)
                } else {
                    writer.call(move |store|store.planning_current(&current)).await
                };
                match check {
                    Ok(true) => (),
                    Ok(false) => cancel.cancel(),
                    Err(error) => {
                        cancel.cancel();
                        let _ = work.await;
                        return Err(error.into());
                    }
                }
            }
        }
    };
    writer
        .call(move |store| {
            if cancel.is_cancelled() {
                return store.interrupt_planning(&job);
            }
            let result = match response {
                Ok(AgentResult::Planner(plan)) => store.adopt_plan(&job, &plan)?,
                Ok(_) => store.planning_failed(
                    &job,
                    PlanFailure::Execution("wrong agent result for Planner".into()),
                )?,
                Err(reason) => store.planning_failed(&job, PlanFailure::Execution(reason))?,
            };
            match result {
                PlanningResult::Planned { mapping } => {
                    tracing::info!(tasks = mapping.len(), "plan committed")
                }
                PlanningResult::RetryAt(retry_at) => {
                    tracing::info!(retry_at, "planning retry scheduled")
                }
                PlanningResult::Failed { failure_id } => {
                    tracing::warn!(%failure_id,"planning needs administrator attention")
                }
                PlanningResult::Superseded => tracing::debug!("discarded superseded plan"),
            }
            Ok(())
        })
        .await?;
    Ok(())
}
