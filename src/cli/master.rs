mod config;
mod state;

use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use swarmit::{
    ConfigObject,
    access::Gateway,
    runtime::{RuntimeError, start_maintainer, start_planner},
    service::{Master, ResponseLimit},
};
use tokio::{
    net::TcpListener,
    task::{JoinHandle, JoinSet},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use super::daemon;
pub use config::MasterFile;
use state::State;

impl MasterFile {
    pub fn run(self) -> Result<std::process::ExitCode> {
        // Keep ownership until the runtime has dropped any straggling
        // streams and joined the last blocking file operations.
        super::logging::run_with_completion(
            async {
                let mut guard = None;
                let result = self.serve(&mut guard).await;
                (result, guard)
            },
            |(result, guard)| {
                drop(guard);
                result?;
                tracing::info!("Master stopped");
                Ok(())
            },
        )
    }

    async fn serve(self, guard: &mut Option<State>) -> Result<()> {
        let (config, authority) = self.load()?;
        let listener = TcpListener::bind(config.grpc)
            .await
            .context("cannot bind gRPC listener")?;
        let address = listener.local_addr()?;
        let limit = ResponseLimit::new(config.response_bytes).context("invalid response size")?;
        let state = guard.insert(State::acquire(&config.state_dir)?);
        let signal = daemon::stop_signal().context("cannot register shutdown signals")?;
        tokio::pin!(signal);
        let stop = CancellationToken::new();
        let (writer, thread) = {
            let recovery = state.recover(&config, stop.clone());
            tokio::pin!(recovery);
            tokio::select! {
                biased;
                _ = &mut signal => {
                    stop.cancel();
                    // Don't release the state lock during synchronous recovery.
                    match recovery.await {
                        Ok((writer, thread)) => {
                            drop(writer);
                            thread.shutdown().await?;
                        }
                        Err(e) if matches!(e.downcast_ref::<swarmit::writer::WriterError>(),
                            Some(swarmit::writer::WriterError::Store(
                                swarmit::store::Error::Artifact(swarmit::artifact::Error::Cancelled)
                            ))) => (),
                        Err(e) => return Err(e),
                    }
                    return Ok(());
                }
                result = &mut recovery => result?,
            }
        };

        let mut jobs = JoinSet::new();
        let count = config.projects.len();
        for ConfigObject(project) in config.projects {
            let id = project.id;
            let planner =
                start_planner(writer.clone(), id.clone(), project.planner.0, stop.clone());
            supervise(&mut jobs, "Planner", &id, planner, &stop);
            let period = Duration::from_millis(project.maintenance_ms);
            let maintainer = start_maintainer(
                writer.clone(),
                id.clone(),
                project.maintainer.0,
                period,
                stop.clone(),
            );
            supervise(&mut jobs, "Maintainer", &id, maintainer, &stop);
        }
        let master = Master::new(Gateway::new(writer, authority)).with_response_limit(limit);
        jobs.spawn(grpc(master, listener, stop.clone()));
        tracing::info!(grpc = %address, projects = count, "Master ready");

        let mut result = tokio::select! {
            biased;
            _ = signal => Ok(()),
            first = jobs.join_next() => {
                let exit = first.expect("started gRPC service");
                exit.map_err(anyhow::Error::from).flatten()
                    .and_then(|_| Err(anyhow!("a Master component exited unexpectedly")))
            }
        };
        stop.cancel();
        while let Some(exit) = jobs.join_next().await {
            record_exit(&mut result, exit.map_err(anyhow::Error::from).flatten());
        }
        let closed = thread.shutdown().await.context("cannot close Master state");
        record_exit(&mut result, closed);
        result
    }
}

fn record_exit(result: &mut Result<()>, exit: Result<()>) {
    if let Err(error) = exit {
        if result.is_err() {
            tracing::error!("additional shutdown error: {error:#}");
        } else {
            *result = Err(error);
        }
    }
}

fn supervise(
    jobs: &mut JoinSet<Result<()>>,
    role: &'static str,
    project: &str,
    handle: JoinHandle<Result<(), RuntimeError>>,
    stop: &CancellationToken,
) {
    let name = format!("{role} for project {project}");
    let stop = stop.clone();
    jobs.spawn(async move {
        handle
            .await
            .with_context(|| name.clone())?
            .with_context(|| name.clone())?;
        ensure!(stop.is_cancelled(), "{name} exited unexpectedly");
        Ok(())
    });
}

async fn grpc(master: Master, listener: TcpListener, stop: CancellationToken) -> Result<()> {
    let service = master.serve_grpc(listener, stop.clone());
    tokio::pin!(service);
    tokio::select! {
        result = &mut service => {
            result.context("gRPC service stopped")?;
            ensure!(stop.is_cancelled(), "gRPC service exited unexpectedly");
            Ok(())
        },
        _ = stop.cancelled() => {
            // An idle HTTP/2 stream must not keep the process alive.
            // The writer still drains admitted transactions on shutdown.
            match timeout(Duration::from_secs(3), service).await {
                Ok(result) => result.context("gRPC shutdown"),
                Err(_) => {
                    tracing::warn!("closing remaining gRPC streams");
                    Ok(())
                }
            }
        }
    }
}
