use std::path::PathBuf;

use anyhow::{Context, Result, anyhow};
use clap::Args;
use serde::Deserialize;
use swarmit::{
    ConfigObject,
    artifact::Shared,
    process::Process,
    slave::{self, Remote, Runner, Workspace},
};
use tokio_util::sync::CancellationToken;

use super::{
    connect::{Connection, diagnostic, text},
    daemon,
};

#[derive(Args)]
pub struct Slave {
    /// Project for this enrollment.
    #[arg(long, env = "SWARMIT_PROJECT", hide_env_values = true)]
    project: String,
    /// JSON with worker process and optional scratch and shared directories.
    #[arg(long, value_name = "PATH")]
    config: PathBuf,
    #[command(flatten)]
    connection: Connection,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    worker: ConfigObject<Process>,
    scratch: Option<PathBuf>,
    shared: Option<PathBuf>,
}

impl Slave {
    pub async fn run(self) -> Result<()> {
        let (base, config) = daemon::load::<Config>(&self.config)?;
        let ConfigObject(mut process) = config.worker;
        daemon::resolve_program(&base, &mut process).context("worker configuration")?;
        let scratch = config
            .scratch
            .map(|dir| daemon::resolve(&base, &dir))
            .transpose()
            .context("invalid scratch directory")?
            .unwrap_or_else(std::env::temp_dir)
            .canonicalize()
            .context("invalid scratch directory")?;
        Workspace::create(&scratch)
            .and_then(Workspace::close)
            .context("cannot create and remove an attempt in the scratch directory")?;
        let shared = config
            .shared
            .map(|dir| daemon::resolve(&base, &dir))
            .transpose()
            .context("invalid shared storage directory")?
            .map(Shared::open)
            .transpose()
            .context("invalid shared storage directory")?;
        let remote = Remote::new(&self.project, self.connection.client()?)?;
        let signal = daemon::stop_signal().context("cannot register shutdown signals")?;
        let stop = CancellationToken::new();
        let runner = Runner::new(remote, process, scratch, shared);
        let run = runner.run(&stop);
        tokio::pin!(run);
        let result = tokio::select! {
            result = &mut run => result,
            _ = signal => {
                stop.cancel();
                run.await
            }
        };
        match result {
            Err(slave::Error::Cancelled) if stop.is_cancelled() => {
                tracing::info!(project_id = self.project, "Slave stopped");
                Ok(())
            }
            result => result.map_err(diagnostic_error),
        }
    }
}

fn diagnostic_error(error: slave::Error) -> anyhow::Error {
    match error {
        slave::Error::Rpc(status) => diagnostic(status),
        slave::Error::Unconfirmed { submission, cause } => {
            diagnostic_error(*cause).context(format!(
                "delivery {} remains unconfirmed",
                text(submission.request_id())
            ))
        }
        other => anyhow!("{}", text(&other.to_string())),
    }
}
