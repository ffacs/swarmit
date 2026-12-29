mod config;
#[cfg(unix)]
mod reload;
mod state;

use std::{net::SocketAddr, time::Duration};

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
        #[cfg(unix)]
        let hangup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
            .context("cannot register access reload signal")?;
        let (config, authority, server) = self.load()?;
        let (listener, http) = bind(config.grpc, config.web).await?;
        let address = listener.local_addr()?;
        let web_address = http.as_ref().map(TcpListener::local_addr).transpose()?;
        let limit = ResponseLimit::new(config.response_bytes).context("invalid response size")?;
        let state = guard.insert(State::acquire(&config.state_dir)?);
        let signal = daemon::stop_signal().context("cannot register shutdown signals")?;
        tokio::pin!(signal);
        let stop = CancellationToken::new();
        let mut jobs = JoinSet::new();
        #[cfg(unix)]
        jobs.spawn(reload::run(
            hangup,
            config.access_file.clone(),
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
        let gateway = Gateway::new(writer, authority);
        if let Some(http) = http {
            let app = swarmit::web::router_with_shutdown(gateway.clone(), limit, stop.clone());
            let service =
                axum::serve(http, app).with_graceful_shutdown(stop.clone().cancelled_owned());
            jobs.spawn(frontend("Web", service, stop.clone()));
        }
        let master = Master::new(gateway).with_response_limit(limit);
        let shutdown = stop.clone();
        let service = async move { master.serve_grpc_with(server, listener, shutdown).await };
        jobs.spawn(frontend("gRPC", service, stop.clone()));
        tracing::info!(grpc = %address, tls=config.tls.is_some(),
            web=web_address.map(tracing::field::display), projects = count, "Master ready");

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

/// Bind both sockets before touching durable state. Reserve a fixed port
/// before letting the OS choose an ephemeral one for the other service.
async fn bind(
    grpc: SocketAddr,
    web: Option<SocketAddr>,
) -> Result<(TcpListener, Option<TcpListener>)> {
    let bind_grpc = async {
        TcpListener::bind(grpc)
            .await
            .context("cannot bind gRPC listener")
    };
    let bind_web = async {
        match web {
            Some(address) => TcpListener::bind(address)
                .await
                .map(Some)
                .context("cannot bind Web listener"),
            None => Ok(None),
        }
    };
    if grpc.port() == 0 {
        let http = bind_web.await?;
        Ok((bind_grpc.await?, http))
    } else {
        Ok((bind_grpc.await?, bind_web.await?))
    }
}

async fn frontend<E: std::error::Error + Send + Sync + 'static>(
    name: &'static str,
    service: impl IntoFuture<Output = std::result::Result<(), E>>,
    stop: CancellationToken,
) -> Result<()> {
    let service = service.into_future();
    tokio::pin!(service);
    tokio::select! {
        result = &mut service => {
            result.with_context(||format!("{name} service stopped"))?;
            ensure!(stop.is_cancelled(), "{name} service exited unexpectedly");
            Ok(())
        },
        _ = stop.cancelled() => {
            // Idle streams or incomplete HTTP bodies must not prevent exit.
            // The writer still drains admitted transactions on shutdown.
            match timeout(Duration::from_secs(3), service).await {
                Ok(result) => result.with_context(||format!("{name} shutdown")),
                Err(_) => {
                    tracing::warn!("closing remaining {name} streams");
                    Ok(())
                }
            }
        }
    }
}
