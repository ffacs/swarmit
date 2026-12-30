//! A single saved connection for interactive project commands. Slaves always
//! use their own explicit enrollment.
use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use clap::Args;
use serde::{Deserialize, Serialize};
use swarmit::{ConfigObject, rpc::GetProjectActivityRequest, service::Client};
use tempfile::NamedTempFile;
use uuid::Uuid;

use super::{
    connect::{Server, address, diagnostic, json, text},
    token::TokenFile,
};

#[derive(Args)]
pub struct Login {
    /// Project to verify and save as the default.
    #[arg(long)]
    project: String,
    #[command(flatten)]
    connection: Options,
    /// Print the verified Master and project as JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Args)]
pub(super) struct Options {
    #[command(flatten)]
    server: Server,
    /// Bearer token file. Required for the first login or a different Master.
    #[arg(long)]
    token_file: Option<PathBuf>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    master: String,
    project: String,
    token_file: PathBuf,
    ca_cert: Option<PathBuf>,
}

fn root() -> Result<PathBuf> {
    Ok(std::env::home_dir()
        .filter(|path| path.is_absolute())
        .context("cannot locate home directory for swarmit login")?
        .join(".swarmit"))
}

fn credential_path(id: Uuid) -> PathBuf {
    Path::new("credentials").join(format!("{id}.swarmit-token"))
}

impl Saved {
    fn load(root: &Path) -> Result<Option<Self>> {
        let bytes = match fs::read(root.join("config.json")) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).context("cannot read Swarmit login"),
        };
        let ConfigObject(saved) = serde_json::from_slice::<ConfigObject<Self>>(&bytes)
            .context("invalid Swarmit login configuration")?;
        // Only a credential created here may be read or retired as a saved token.
        let id = saved
            .token_file
            .file_stem()
            .and_then(|s| s.to_str())
            .and_then(|s| Uuid::parse_str(s).ok());
        ensure!(
            id.is_some_and(|id| credential_path(id) == saved.token_file),
            "invalid saved credential path"
        );
        ensure!(
            saved.ca_cert.as_ref().is_none_or(|path| path.is_absolute()),
            "expected an absolute saved CA certificate path"
        );
        Ok(Some(saved))
    }

    fn save(&self, root: &Path, new_token: Option<&str>) -> Result<()> {
        let mut dirs = fs::DirBuilder::new();
        dirs.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dirs.mode(0o700);
        }
        let credentials = root.join("credentials");
        dirs.create(&credentials)
            .context("cannot create login directory")?;
        ensure!(
            credentials.symlink_metadata()?.is_dir(),
            "expected a credentials directory"
        );
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join("login.lock"))?;
        lock.try_lock()
            .context("another login is updating the saved connection")?;
        let previous = Self::load(root)?;
        let mut config = NamedTempFile::new_in(root)?;
        serde_json::to_writer_pretty(&mut config, self)?;
        writeln!(config)?;
        config.as_file().sync_all()?;

        // Publish the credential first under a fresh name. The config rename
        // commits the pair, so a failed update never changes the old login.
        let target = root.join(&self.token_file);
        if let Some(token) = new_token {
            let mut copy = NamedTempFile::new_in(&credentials)?;
            writeln!(copy, "{token}")?;
            copy.as_file().sync_all()?;
            copy.persist_noclobber(&target)?;
        } else {
            ensure!(
                previous
                    .as_ref()
                    .is_some_and(|old| old.token_file == self.token_file),
                "login changed while verifying the project, retry the switch"
            );
        }
        if let Err(e) = config.persist(root.join("config.json")) {
            if new_token.is_some() {
                let _ = fs::remove_file(target);
            }
            return Err(e.error).context("cannot save Swarmit login");
        }
        if let Some(old) = previous
            && old.token_file != self.token_file
        {
            let _ = fs::remove_file(root.join(old.token_file));
        }
        Ok(())
    }
}

impl Options {
    fn resolve(&mut self, project: Option<String>) -> Result<(String, TokenFile)> {
        // An explicit token and project remain a standalone connection, including
        // the original loopback default for scripts that omit --master.
        let (project, token_file) = if let Some(path) = self.token_file.take() {
            (project.context("--token-file requires --project")?, path)
        } else {
            let root = root()?;
            let saved = Saved::load(&root)?
                .context("no saved login, run swarmit login --project <id> --token-file <path>")?;
            if let Some(master) = &self.server.master {
                ensure!(
                    address(master)? == address(&saved.master)?,
                    "a different Master requires --token-file"
                );
            }
            self.server.master = Some(saved.master);
            self.server.ca_cert = self.server.ca_cert.take().or(saved.ca_cert);
            (
                project.unwrap_or(saved.project),
                root.join(saved.token_file),
            )
        };
        ensure!(!project.trim().is_empty(), "project must not be blank");
        Ok((project, TokenFile { token_file }))
    }

    pub fn open(mut self, project: Option<String>) -> Result<(Client, String)> {
        let (project, file) = self.resolve(project)?;
        Ok((self.server.client(&file.read()?)?, project))
    }
}

impl Login {
    pub async fn run(self) -> Result<()> {
        let mut options = self.connection;
        let replace_token = options.token_file.is_some();
        let (project, file) = options.resolve(Some(self.project))?;
        let token = file.read()?;
        let server = options.server;
        let client = server.client(&token)?;
        let request = GetProjectActivityRequest {
            project_id: project.clone(),
            request_id: Uuid::new_v4().to_string(),
            details: false,
        };
        let reply = client
            .unary(&request, |mut c, r| async move {
                c.get_project_activity(r).await
            })
            .await
            .map_err(diagnostic)?;
        ensure!(
            reply.body.project_id == project,
            "unexpected project in login response"
        );

        let root = root()?;
        let saved = Saved {
            master: server.master().to_owned(),
            project,
            token_file: if replace_token {
                credential_path(Uuid::new_v4())
            } else {
                file.token_file.strip_prefix(&root)?.to_owned()
            },
            ca_cert: server.ca_cert.map(fs::canonicalize).transpose()?,
        };
        saved.save(&root, replace_token.then_some(token.as_str()))?;
        if self.json {
            json(
                &mut io::stdout().lock(),
                serde_json::json!({
                    "master": saved.master, "project": saved.project
                }),
            )
        } else {
            writeln!(
                io::stdout().lock(),
                "Logged in to {}  project {}",
                text(&saved.master),
                text(&saved.project)
            )?;
            Ok(())
        }
    }
}
