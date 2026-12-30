mod config;
#[cfg(unix)]
mod reload;
mod state;

use std::{collections::HashMap, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow, ensure};
use swarmit::{
    ConfigObject,
    access::Gateway,
    runtime::{RuntimeError, start_maintainer_with_trigger},
    service::{Master, ResponseLimit},
    ssh,
};
use tokio::{
    net::TcpListener,
    sync::Notify,
    task::{JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;

use super::daemon;
pub use config::{Check, MasterFile};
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
        #[cfg(unix)]
        let hangup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
            .context("cannot register access reload signal")?;
        let (config, authority) = self.load()?;
        let listener = TcpListener::bind(config.ssh)
            .await
            .context("cannot bind SSH listener")?;
        let address = listener.local_addr()?;
        let limit = ResponseLimit::new(config.response_bytes).context("invalid response size")?;
        let state = guard.insert(State::acquire(&config.state_dir)?);
        let host_key = super::keys::load_or_generate(&config.state_dir.join("host_ed25519"))?;
        let fingerprint = ssh::fingerprint(host_key.public_key());
        let signal = daemon::stop_signal().context("cannot register shutdown signals")?;
        tokio::pin!(signal);
        let stop = CancellationToken::new();
        let mut jobs = JoinSet::new();
        #[cfg(unix)]
        jobs.spawn(reload::run(
            hangup,
            config.access_source(),
            authority.clone(),
            stop.clone(),
        ));
        let (writer, thread) = {
            let recovery = state.recover(&config, stop.clone());
            tokio::pin!(recovery);
            tokio::select! {
                biased;
                _ = &mut signal => {
                    stop.cancel();
                    // Don't release the state lock during synchronous recovery.
                    let mut result = match recovery.await {
                        Ok((writer, thread)) => {
                            drop(writer);
                            thread.shutdown().await.context("cannot close Master state")
                        }
                        Err(e) if matches!(e.downcast_ref::<swarmit::writer::WriterError>(),
                            Some(swarmit::writer::WriterError::Store(
                                swarmit::store::Error::Artifact(swarmit::artifact::Error::Cancelled)
                            ))) => Ok(()),
                        Err(e) => Err(e),
                    };
                    drain(&mut jobs, &mut result).await;
                    return result;
                }
                result = &mut recovery => match result {
                    Ok(opened) => opened,
                    Err(e) => {
                        stop.cancel();
                        let mut result = Err(e);
                        drain(&mut jobs,&mut result).await;
                        return result;
                    }
                }
            }
        };

        let count = config.projects.len();
        let mut triggers = HashMap::new();
        for ConfigObject(project) in config.projects {
            let id = project.id;
            let period = Duration::from_millis(project.maintenance_ms);
            let trigger = Arc::new(Notify::new());
            triggers.insert(id.clone(), trigger.clone());
            let maintainer = start_maintainer_with_trigger(
                writer.clone(),
                id.clone(),
                project.maintainer.0,
                period,
                trigger,
                stop.clone(),
            );
            supervise(&mut jobs, "Maintainer", &id, maintainer, &stop);
        }
        let gateway = Gateway::new(writer, authority);
        let web = config
            .web
            .then(|| swarmit::web::router_with_shutdown(gateway.clone(), limit, stop.clone()));
        let master = Master::new(gateway)
            .with_response_limit(limit)
            .with_maintenance_triggers(triggers);
        jobs.spawn(ssh::serve(listener, host_key, master, web, stop.clone()));
        tracing::info!(
            ssh = %address, host_key = %fingerprint, web = config.web,
            projects = count, "Master ready"
        );

        let mut result = tokio::select! {
            biased;
            _ = signal => Ok(()),
            first = jobs.join_next() => {
                let exit = first.expect("started SSH service");
                exit.map_err(anyhow::Error::from).flatten()
                    .and_then(|_| Err(anyhow!("a Master component exited unexpectedly")))
            }
        };
        stop.cancel();
        drain(&mut jobs, &mut result).await;
        let closed = thread.shutdown().await.context("cannot close Master state");
        record_exit(&mut result, closed);
        result
    }
}

async fn drain(jobs: &mut JoinSet<Result<()>>, result: &mut Result<()>) {
    while let Some(exit) = jobs.join_next().await {
        record_exit(result, exit.map_err(anyhow::Error::from).flatten());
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
