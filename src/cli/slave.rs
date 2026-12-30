use std::{collections::BTreeMap, path::PathBuf};

use anyhow::{Context, Result, anyhow, ensure};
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
use tokio::task::JoinSet;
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
    #[serde(default)]
    capabilities: Vec<String>,
    #[serde(default = "default_concurrency")]
    concurrency: usize,
    #[serde(default)]
    git_metadata: bool,
    #[serde(default)]
    caches: BTreeMap<String, PathBuf>,
    #[serde(default)]
    stage_ignore: Vec<String>,
}

fn default_response() -> u32 {
    DEFAULT_RESPONSE_BYTES.get()
}

fn default_concurrency() -> usize {
    1
}

impl Slave {
    pub async fn run(self) -> Result<()> {
        let (base, config) = daemon::load::<Config>(&self.config)?;
        ensure!(
            (1..=64).contains(&config.concurrency),
            "concurrency must be between 1 and 64"
        );
        for cap in &config.capabilities {
            ensure!(
                !cap.trim().is_empty()
                    && cap.chars().count() <= 64
                    && !cap.chars().any(char::is_control),
                "capabilities must be nonblank tags of at most 64 characters without control characters"
            );
        }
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
        let mut caches = BTreeMap::new();
        for (env_name, raw_path) in config.caches {
            ensure!(
                !env_name.is_empty() && !env_name.contains(['\0', '=']),
                "invalid cache environment variable name"
            );
            let resolved = daemon::resolve(&base, &raw_path)
                .with_context(|| format!("invalid cache path for {}", text(&env_name)))?;
            std::fs::create_dir_all(&resolved)
                .with_context(|| format!("cannot prepare cache dir for {}", text(&env_name)))?;
            let canonical = resolved.canonicalize().with_context(|| {
                format!("cannot canonicalize cache dir for {}", text(&env_name))
            })?;
            caches.insert(env_name, canonical.to_string_lossy().into_owned());
        }
        let git_metadata = config.git_metadata;
        for entry in &config.stage_ignore {
            ensure!(
                !entry.trim().is_empty()
                    && !entry.contains('\0')
                    && !entry.starts_with('/')
                    && !entry.ends_with('/')
                    && !entry
                        .split('/')
                        .any(|c| c.is_empty() || c == "." || c == ".." || c == ".git"),
                "invalid stage_ignore pattern {}",
                text(entry)
            );
        }
        let stage_ignore = config.stage_ignore;
        let key = match config.identity {
            Some(path) => ssh::read_key(&daemon::resolve(&base, &path)?)?,
            None => keys::load_or_generate(&base.join("slave_ed25519"))?,
        };
        let address = socket(config.master.as_deref().unwrap_or("ssh://127.0.0.1:7331"))?;
        let target = ssh::Target::new(address, key, config.host_key)?;
        let limit = ResponseLimit::new(config.response_bytes)
            .context("response_bytes must be at least 1024")?;
        let signal = daemon::stop_signal().context("cannot register shutdown signals")?;
        let stop = CancellationToken::new();

        if config.concurrency == 1 {
            let client = Client::new(target.channel(), limit);
            let remote =
                Remote::new(&config.project, client)?.with_capabilities(config.capabilities);
            let runner = Runner::new(remote, process, scratch, shared)
                .with_git_metadata(git_metadata)
                .with_caches(caches)
                .with_stage_ignore(stage_ignore);
            let run = runner.run(&stop);
            tokio::pin!(run);
            let result = tokio::select! {
                result = &mut run => result,
                _ = signal => {
                    stop.cancel();
                    run.await
                }
            };
            return match result {
                Err(slave::Error::Cancelled) if stop.is_cancelled() => {
                    tracing::info!(project_id = config.project, "Slave stopped");
                    Ok(())
                }
                result => result.map_err(diagnostic_error),
            };
        }

        let channel = target.channel();
        let mut workers = JoinSet::new();
        for idx in 0..config.concurrency {
            let slot = (idx > 0).then_some(idx as u8);
            let client = Client::new_with_slot(channel.clone(), limit, slot);
            let remote = Remote::new(&config.project, client)?
                .with_capabilities(config.capabilities.clone());
            let runner = Runner::new(remote, process.clone(), scratch.clone(), shared.clone())
                .with_git_metadata(git_metadata)
                .with_caches(caches.clone())
                .with_stage_ignore(stage_ignore.clone());
            let stop_slot = stop.clone();
            workers.spawn(async move { runner.run(&stop_slot).await });
        }
        let first_err = tokio::select! {
            _ = signal => {
                stop.cancel();
                None
            }
            done = workers.join_next() => {
                stop.cancel();
                match done {
                    Some(Ok(Ok(()))) => None,
                    Some(Ok(Err(e))) => Some(e),
                    Some(Err(_)) => Some(slave::Error::Stopped),
                    None => None,
                }
            }
        };
        let mut result = match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        };
        while let Some(done) = workers.join_next().await {
            if result.is_ok() {
                match done {
                    Ok(Err(slave::Error::Cancelled)) if stop.is_cancelled() => (),
                    Ok(Err(e)) => result = Err(e),
                    Err(_) => result = Err(slave::Error::Stopped),
                    Ok(Ok(())) => (),
                }
            }
        }
        match result {
            Ok(()) => {
                tracing::info!(
                    project_id = config.project,
                    concurrency = config.concurrency,
                    "Slave stopped"
                );
                Ok(())
            }
            Err(slave::Error::Cancelled) if stop.is_cancelled() => {
                tracing::info!(
                    project_id = config.project,
                    concurrency = config.concurrency,
                    "Slave stopped"
                );
                Ok(())
            }
            Err(e) => Err(diagnostic_error(e)),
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
