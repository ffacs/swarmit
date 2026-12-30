use std::path::PathBuf;

use anyhow::{Context, Result, anyhow};
use clap::Args;
use serde::Deserialize;
use swarmit::{
    ConfigObject,
    artifact::Shared,
    process::Process,
    service::{Client, DEFAULT_RESPONSE_BYTES, ResponseLimit},
    slave::{self, Remote, Runner, Workspace},
    ssh,
};
use tokio_util::sync::CancellationToken;

use super::{
    connect::{diagnostic, socket, text},
    daemon, keys,
};

#[derive(Args)]
pub struct Slave {
    /// JSON with the Master connection, project, worker and workspace settings.
    #[arg(long, value_name = "PATH")]
    config: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    project: String,
    host_key: String,
    master: Option<String>,
    identity: Option<PathBuf>,
    #[serde(default = "default_response")]
    response_bytes: u32,
    worker: ConfigObject<Process>,
    scratch: Option<PathBuf>,
    shared: Option<PathBuf>,
}

fn default_response() -> u32 {
    DEFAULT_RESPONSE_BYTES.get()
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
        let key = match config.identity {
            Some(path) => ssh::read_key(&daemon::resolve(&base, &path)?)?,
            None => keys::load_or_generate(&base.join("slave_ed25519"))?,
        };
        let address = socket(config.master.as_deref().unwrap_or("ssh://127.0.0.1:7331"))?;
        let target = ssh::Target::new(address, key, config.host_key)?;
        let limit = ResponseLimit::new(config.response_bytes)
            .context("response_bytes must be at least 1024")?;
        let client = Client::new(target.channel(), limit);
        let remote = Remote::new(&config.project, client)?;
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
                tracing::info!(project_id = config.project, "Slave stopped");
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
