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
    rpc::{
        self, GetArtifactDiffRequest, ListArtifactsRequest, ReadArtifactFileRequest,
        RegisterArtifactRequest,
    },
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
    /// Register a new File or empty Git artifact into a running project (admin only).
    Register {
        /// New artifact ID within the project.
        #[arg(value_name = "ARTIFACT_ID")]
        artifact_id: String,
        /// Artifact kind: file or git.
        #[arg(long, value_parser = ["file", "git"])]
        kind: String,
        /// Optional initial content file for a File artifact (use - for stdin, max 16 MiB).
        #[arg(long, value_name = "PATH", conflicts_with = "content")]
        file: Option<PathBuf>,
        /// Optional inline UTF-8 initial content for a File artifact.
        #[arg(long, value_name = "TEXT", conflicts_with = "file")]
        content: Option<String>,
        #[command(flatten)]
        project: Project,
    },
    /// Read a bounded UTF-8 text preview of a File artifact or a file inside a Git artifact.
    Read {
        /// Registered artifact ID.
        #[arg(value_name = "ARTIFACT_ID")]
        artifact_id: String,
        /// Specific revision to read (defaults to the artifact's current head revision).
        #[arg(long, value_name = "REV")]
        revision: Option<String>,
        /// Relative file path inside a Git artifact (omit for File artifacts).
        #[arg(long, value_name = "PATH")]
        path: Option<String>,
        /// Maximum bytes to return (default 65536, max 1048576).
        #[arg(
            long,
            value_name = "BYTES",
            default_value_t = 65_536,
            value_parser = clap::value_parser!(u32).range(1..=1_048_576)
        )]
        max_bytes: u32,
        #[command(flatten)]
        project: Project,
    },
    /// Show a bounded unified diff between two Git artifact revisions.
    Diff {
        /// Registered Git artifact ID.
        #[arg(value_name = "ARTIFACT_ID")]
        artifact_id: String,
        /// Base revision (omit to diff from an empty tree).
        #[arg(long, value_name = "REV")]
        base: Option<String>,
        /// Target revision (defaults to the artifact's current head revision).
        #[arg(long, value_name = "REV")]
        target: Option<String>,
        /// Optional relative path prefixes to restrict the diff (repeatable).
        #[arg(long = "path", value_name = "PREFIX")]
        paths: Vec<String>,
        /// Maximum UTF-8 bytes of diff text to return (default 131072, max 1048576).
        #[arg(
            long,
            value_name = "BYTES",
            default_value_t = 131_072,
            value_parser = clap::value_parser!(u32).range(1..=1_048_576)
        )]
        max_bytes: u32,
        #[command(flatten)]
        project: Project,
    },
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
    #[arg(long)]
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
            Self::List(project)
            | Self::Register { project, .. }
            | Self::Read { project, .. }
            | Self::Diff { project, .. } => project.json,
            Self::ImportFile { .. } | Self::ImportGit { .. } => false,
        }
    }

    pub async fn run(self) -> Result<ExitCode> {
        match self {
            Self::List(project) => {
                list(project).await?;
                return Ok(ExitCode::SUCCESS);
            }
            Self::Register {
                artifact_id,
                kind,
                file,
                content,
                project,
            } => {
                register_artifact(project, artifact_id, kind, file, content).await?;
                return Ok(ExitCode::SUCCESS);
            }
            Self::Read {
                artifact_id,
                revision,
                path,
                max_bytes,
                project,
            } => {
                read_artifact(project, artifact_id, revision, path, max_bytes).await?;
                return Ok(ExitCode::SUCCESS);
            }
            Self::Diff {
                artifact_id,
                base,
                target,
                paths,
                max_bytes,
                project,
            } => {
                diff_artifact(project, artifact_id, base, target, paths, max_bytes).await?;
                return Ok(ExitCode::SUCCESS);
            }
            _ => (),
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
            Self::List(_) | Self::Register { .. } | Self::Read { .. } | Self::Diff { .. } => {
                unreachable!("handled before spawning import")
            }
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

async fn register_artifact(
    project: Project,
    artifact_id: String,
    kind: String,
    file: Option<PathBuf>,
    content: Option<String>,
) -> Result<()> {
    let s = project.open()?;
    let rpc_kind = match kind.as_str() {
        "file" => rpc::ArtifactKind::File,
        "git" => rpc::ArtifactKind::Git,
        _ => bail!("kind must be file or git"),
    };
    let initial_bytes = match (file, content) {
        (Some(path), None) => Some(crate::cli::request_file(&path, "initial content")?),
        (None, Some(text)) => Some(text.into_bytes()),
        (None, None) => None,
        (Some(_), Some(_)) => bail!("specify at most one of --file or --content"),
    };
    ensure!(
        rpc_kind == rpc::ArtifactKind::File || initial_bytes.is_none(),
        "--file and --content are only supported for --kind file"
    );
    let body = RegisterArtifactRequest {
        project_id: s.project.clone(),
        request_id: s.request_id.clone(),
        artifact_id,
        kind: rpc_kind.into(),
        initial_bytes,
    };
    s.invoke(
        &body,
        |mut client, request| async move { client.register_artifact(request).await },
        |out, reply, machine| {
            let summary = reply
                .artifact
                .context("missing artifact summary in register response")?;
            let kind_str = match rpc::ArtifactKind::try_from(summary.kind)? {
                rpc::ArtifactKind::File => "file",
                rpc::ArtifactKind::Git => "git",
                rpc::ArtifactKind::Unspecified => bail!("missing artifact kind"),
            };
            if machine {
                return json(
                    out,
                    serde_json::json!({
                        "project_id": reply.project_id,
                        "created": reply.created,
                        "artifact": {
                            "id": summary.id,
                            "kind": kind_str,
                            "revision": summary.revision,
                        },
                    }),
                );
            }
            let rev = summary.revision.as_deref().unwrap_or("unpublished");
            writeln!(
                out,
                "Registered {} ({})  {}  {}",
                text(&summary.id),
                kind_str,
                text(&reply.project_id),
                text(rev)
            )?;
            Ok(())
        },
    )
    .await
}

async fn read_artifact(
    project: Project,
    artifact_id: String,
    revision: Option<String>,
    path: Option<String>,
    max_bytes: u32,
) -> Result<()> {
    let s = project.open()?;
    let body = ReadArtifactFileRequest {
        project_id: s.project.clone(),
        request_id: s.request_id.clone(),
        artifact_id,
        revision,
        path,
        max_bytes: Some(max_bytes),
    };
    s.invoke(
        &body,
        |mut client, request| async move { client.read_artifact_file(request).await },
        |out, reply, machine| {
            let kind = match rpc::ArtifactKind::try_from(reply.kind)? {
                rpc::ArtifactKind::File => "file",
                rpc::ArtifactKind::Git => "git",
                rpc::ArtifactKind::Unspecified => bail!("missing artifact kind"),
            };
            if machine {
                return json(
                    out,
                    serde_json::json!({
                        "project_id": reply.project_id,
                        "artifact_id": reply.artifact_id,
                        "kind": kind,
                        "revision": reply.revision,
                        "path": reply.path,
                        "total_bytes": reply.total_bytes,
                        "truncated": reply.truncated,
                        "encoding": reply.encoding,
                        "content": reply.content,
                    }),
                );
            }
            if let Some(content) = reply.content {
                out.write_all(content.as_bytes())?;
                if !content.ends_with('\n') {
                    writeln!(out)?;
                }
                if reply.truncated {
                    writeln!(
                        out,
                        "[truncated: returned {} of {} bytes]",
                        content.len(),
                        reply.total_bytes
                    )?;
                }
            } else {
                writeln!(
                    out,
                    "Binary {} artifact {}@{} ({} bytes)",
                    kind,
                    text(&reply.artifact_id),
                    text(&reply.revision),
                    reply.total_bytes
                )?;
            }
            Ok(())
        },
    )
    .await
}

async fn diff_artifact(
    project: Project,
    artifact_id: String,
    base_revision: Option<String>,
    target_revision: Option<String>,
    paths: Vec<String>,
    max_bytes: u32,
) -> Result<()> {
    let s = project.open()?;
    let body = GetArtifactDiffRequest {
        project_id: s.project.clone(),
        request_id: s.request_id.clone(),
        artifact_id,
        base_revision,
        target_revision,
        paths,
        max_bytes: Some(max_bytes),
    };
    s.invoke(
        &body,
        |mut client, request| async move { client.get_artifact_diff(request).await },
        |out, reply, machine| {
            if machine {
                return json(
                    out,
                    serde_json::json!({
                        "project_id": reply.project_id,
                        "artifact_id": reply.artifact_id,
                        "base_revision": reply.base_revision,
                        "target_revision": reply.target_revision,
                        "changed_paths": reply.changed_paths,
                        "diff": reply.diff,
                        "truncated": reply.truncated,
                    }),
                );
            }
            if reply.diff.is_empty() {
                writeln!(out, "No changes.")?;
            } else {
                out.write_all(reply.diff.as_bytes())?;
                if !reply.diff.ends_with('\n') {
                    writeln!(out)?;
                }
            }
            if reply.truncated {
                writeln!(out, "[diff truncated at {max_bytes} bytes]")?;
            }
            Ok(())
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
