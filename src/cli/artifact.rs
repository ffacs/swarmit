//! Local operator commands. Importing by value does not update the
//! integration snapshot or touch a running Master's database.
use std::{
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
};

use anyhow::{Context, Result, bail, ensure};
use clap::{Args, Subcommand};
use swarmit::{artifact::Shared, store::Artifact};
use tokio_util::sync::CancellationToken;

use super::{
    connect::{json, text},
    daemon,
};

#[derive(Subcommand)]
pub enum Command {
    /// Copy a file into immutable storage and print its JSON descriptor.
    ImportFile {
        #[command(flatten)]
        target: Target,
        /// Local regular file to pin by content.
        #[arg(long, value_name = "PATH")]
        source: PathBuf,
    },
    /// Pin a Git commit or initialize an empty repository. Print the JSON descriptor.
    ImportGit {
        #[command(flatten)]
        target: Target,
        /// Local Git repository to import from.
        #[arg(
            long,
            value_name = "PATH",
            required_unless_present = "empty",
            requires = "commit",
            conflicts_with = "empty"
        )]
        source: Option<PathBuf>,
        /// Full commit ID. Local changes and later commits are excluded.
        #[arg(
            long,
            value_name = "OID",
            requires = "source",
            conflicts_with = "empty"
        )]
        commit: Option<String>,
        /// Start with an empty repository instead of importing a commit.
        #[arg(long)]
        empty: bool,
    },
}

#[derive(Args)]
pub struct Target {
    /// Artifact ID within the project.
    artifact_id: String,
    /// Project that will use the artifact.
    #[arg(long, env = "SWARMIT_PROJECT", hide_env_values = true)]
    project: String,
    /// Existing shared directory mounted by the Master and Slaves.
    #[arg(long, value_name = "DIR")]
    shared: PathBuf,
}

impl Target {
    fn open(&self) -> Result<Shared> {
        ensure!(
            !self.artifact_id.trim().is_empty() && !self.project.trim().is_empty(),
            "project and artifact IDs must not be blank"
        );
        Shared::open(&self.shared).context("invalid shared storage directory")
    }
}

impl Command {
    pub async fn run(self) -> Result<ExitCode> {
        let signal = daemon::stop_signal().context("cannot register shutdown signals")?;
        tokio::pin!(signal);
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let mut import = tokio::task::spawn_blocking(move || self.import(&stop));
        let result = tokio::select! {
            biased;
            _ = &mut signal => {
                cancel.cancel();
                // Wait for temporary files to be discarded even if the
                // import crossed its final cancellation check.
                let _ = import.await;
                Err(anyhow::anyhow!("artifact import cancelled"))
            }
            result = &mut import => result.context("artifact import interrupted")?,
        };
        // A supervising process can stop consuming either pipe. Unlike
        // spawn_blocking, this thread need not delay runtime shutdown once
        // the import has finished and only the diagnostic or JSON remains.
        let (tx, printed) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("swarmit-output".into())
            .spawn(move || {
                let _ = tx.send(report(result));
            })?;
        if cancel.is_cancelled() {
            let _ = tokio::time::timeout(std::time::Duration::from_millis(200), printed).await;
            return Ok(ExitCode::FAILURE);
        }
        tokio::select! {
            biased;
            _ = signal => Ok(ExitCode::FAILURE),
            result = printed => result.context("artifact output interrupted"),
        }
    }

    fn import(self, cancel: &CancellationToken) -> Result<Artifact> {
        Ok(match self {
            Self::ImportFile { target, source } => target
                .open()?
                .import_file(&target.project, &target.artifact_id, source, cancel)
                .context("cannot import file")?,
            Self::ImportGit {
                target,
                source,
                commit,
                empty,
            } => {
                let seed = match (source.as_deref(), commit.as_deref(), empty) {
                    (Some(path), Some(id), false) => Some((path, id)),
                    (None, None, true) => None,
                    _ => bail!("provide --source and --commit together or use --empty"),
                };
                target
                    .open()?
                    .import_git(&target.project, &target.artifact_id, seed, cancel)
                    .context("cannot initialize shared repository")?
            }
        })
    }
}

fn report(result: Result<Artifact>) -> ExitCode {
    let result = result.and_then(|artifact| {
        let mut out = io::stdout().lock();
        json(&mut out, &artifact)?;
        out.flush()?;
        Ok(())
    });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let _ = writeln!(
                io::stderr().lock(),
                "swarmit: {}",
                text(&format!("{error:#}"))
            );
            ExitCode::FAILURE
        }
    }
}
