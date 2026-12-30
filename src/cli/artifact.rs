//! Local operator commands. Importing by value does not update the
//! integration snapshot or touch a running Master's database.
use std::{
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
};

use anyhow::{Context, Result, bail, ensure};
use clap::{Args, Subcommand};
use swarmit::{
    artifact::Shared,
    rpc::{self, ListArtifactsRequest},
    store::{Artifact, ArtifactKind, ArtifactSummary, ProjectArtifacts},
};
use tokio_util::sync::CancellationToken;

use super::{
    connect::{Project, json, text, utc},
    daemon,
};

#[derive(Subcommand)]
pub enum Command {
    /// List registered artifacts for one project without exposing storage URIs.
    List(Project),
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
    pub fn wants_json(&self) -> bool {
        match self {
            Self::List(project) => project.json,
            Self::ImportFile { .. } | Self::ImportGit { .. } => false,
        }
    }

    pub async fn run(self) -> Result<ExitCode> {
        if let Self::List(project) = self {
            list(project).await?;
            return Ok(ExitCode::SUCCESS);
        }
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
            Self::List(_) => unreachable!("handled before spawning import"),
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

fn list_report(out: &mut dyn Write, listed: &ProjectArtifacts, machine: bool) -> Result<()> {
    if machine {
        return json(out, listed);
    }
    writeln!(
        out,
        "{}  {} artifact(s)  observed at {}",
        text(&listed.project_id),
        listed.artifacts.len(),
        utc(listed.observed_at)
    )?;
    for item in &listed.artifacts {
        let kind = match item.kind {
            ArtifactKind::File => "file",
            ArtifactKind::Git => "git",
        };
        let rev = item.revision.as_deref().unwrap_or("unpublished");
        writeln!(out, "  {}  {}  {}", text(&item.id), kind, text(rev))?;
    }
    Ok(())
}

async fn list(project: Project) -> Result<()> {
    let s = project.open()?;
    let body = ListArtifactsRequest {
        project_id: s.project.clone(),
        request_id: s.request_id.clone(),
    };
    s.invoke(
        &body,
        |mut client, request| async move { client.list_artifacts(request).await },
        |out, reply, machine| {
            ensure!(
                reply.project_id == body.project_id,
                "unexpected project in artifact list"
            );
            let mut artifacts = Vec::with_capacity(reply.artifacts.len());
            for item in reply.artifacts {
                ensure!(!item.id.trim().is_empty(), "missing artifact ID");
                let kind = match rpc::ArtifactKind::try_from(item.kind)? {
                    rpc::ArtifactKind::File => ArtifactKind::File,
                    rpc::ArtifactKind::Git => ArtifactKind::Git,
                    rpc::ArtifactKind::Unspecified => bail!("missing artifact kind"),
                };
                artifacts.push(ArtifactSummary {
                    id: item.id,
                    kind,
                    revision: item.revision,
                });
            }
            list_report(
                out,
                &ProjectArtifacts {
                    project_id: reply.project_id,
                    observed_at: reply.observed_at,
                    artifacts,
                },
                machine,
            )
        },
    )
    .await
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
