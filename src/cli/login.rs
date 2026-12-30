//! Only a verified connection becomes the default. Slaves do not read it.
use super::{
    connect::{diagnostic, json, socket, text},
    keys,
};
use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::{self, File},
    io::{self, IsTerminal, Write},
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
};
use swarmit::{
    ConfigObject,
    rpc::GetProjectActivityRequest,
    service::{Client, DEFAULT_RESPONSE_BYTES, ResponseLimit},
    ssh,
};
use tempfile::NamedTempFile;
use uuid::Uuid;

#[derive(Args)]
pub struct Login {
    /// Project to verify and save.
    #[arg(long)]
    project: String,
    #[command(flatten)]
    connection: Options,
    /// Verified SHA256 fingerprint printed by the Master. Required on first noninteractive login.
    #[arg(long)]
    host_key: Option<String>,
    /// Existing OpenSSH Ed25519 private key. Default ~/.swarmit/id_ed25519.
    #[arg(long)]
    identity: Option<PathBuf>,
    #[arg(long)]
    pub json: bool,
}

#[derive(Args)]
pub(super) struct Options {
    /// SSH Master URL (default ssh://127.0.0.1:7331).
    #[arg(long)]
    master: Option<String>,
    /// Maximum response bytes.
    #[arg(
        long,
        default_value_t = DEFAULT_RESPONSE_BYTES.get(),
        value_parser = clap::value_parser!(u32).range(1024..)
    )]
    response_bytes: u32,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    master: String,
    project: String,
    host_key: String,
    identity: PathBuf,
}

fn root() -> Result<PathBuf> {
    Ok(std::env::home_dir()
        .filter(|p| p.is_absolute())
        .context("cannot locate home directory for swarmit login")?
        .join(".swarmit"))
}
impl Saved {
    fn load(root: &Path) -> Result<Option<Self>> {
        let bytes = match fs::read(root.join("config.json")) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).context("cannot read Swarmit login"),
        };
        let ConfigObject(saved) = serde_json::from_slice::<ConfigObject<Self>>(&bytes)
            .context("invalid SSH login configuration. Move the old ~/.swarmit/config.json aside and run swarmit login")?;
        ensure!(saved.identity.is_absolute(), "invalid saved SSH identity");
        Ok(Some(saved))
    }
    fn save(&self, root: &Path) -> Result<()> {
        let mut config = NamedTempFile::new_in(root)?;
        serde_json::to_writer_pretty(&mut config, self)?;
        writeln!(config)?;
        config.as_file().sync_all()?;
        config
            .persist(root.join("config.json"))
            .context("cannot save Swarmit login")?;
        Ok(())
    }
    fn target(self) -> Result<ssh::Target> {
        ssh::Target::new(
            socket(&self.master)?,
            ssh::read_key(&self.identity)?,
            self.host_key,
        )
    }
}

pub(super) fn saved_target(
    master: Option<&str>,
    project: Option<String>,
) -> Result<(ssh::Target, String)> {
    let saved =
        Saved::load(&root()?)?.context("no saved login, run swarmit login --project <id>")?;
    if let Some(master) = master {
        ensure!(
            socket(master)? == socket(&saved.master)?,
            "a different Master requires swarmit login"
        );
    }
    let project = project.unwrap_or_else(|| saved.project.clone());
    ensure!(!project.trim().is_empty(), "project must not be blank");
    Ok((saved.target()?, project))
}

#[derive(Hash, PartialEq, Eq)]
struct PoolKey {
    socket: String,
    host_key: String,
    identity: PathBuf,
    response_bytes: u32,
}

static SESSION_CLIENTS: OnceLock<Mutex<HashMap<PoolKey, Client>>> = OnceLock::new();

impl Options {
    pub fn open(self, project: Option<String>) -> Result<(Client, String)> {
        let saved =
            Saved::load(&root()?)?.context("no saved login, run swarmit login --project <id>")?;
        if let Some(master) = self.master.as_deref() {
            ensure!(
                socket(master)? == socket(&saved.master)?,
                "a different Master requires swarmit login"
            );
        }
        let project = project.unwrap_or_else(|| saved.project.clone());
        ensure!(!project.trim().is_empty(), "project must not be blank");
        let limit = ResponseLimit::new(self.response_bytes).context("invalid response bytes")?;
        if super::session::is_active() {
            let key = PoolKey {
                socket: socket(&saved.master)?,
                host_key: saved.host_key.clone(),
                identity: saved.identity.clone(),
                response_bytes: self.response_bytes,
            };
            let pool = SESSION_CLIENTS.get_or_init(|| Mutex::new(HashMap::new()));
            if let Some(client) = pool
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&key)
                .cloned()
            {
                return Ok((client, project));
            }
            let target = saved.target()?;
            let client = Client::new(target.channel(), limit);
            pool.lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key, client.clone());
            return Ok((client, project));
        }
        let target = saved.target()?;
        Ok((Client::new(target.channel(), limit), project))
    }
}

impl Login {
    pub async fn run(self) -> Result<()> {
        ensure!(!self.project.trim().is_empty(), "project must not be blank");
        let root = root()?;
        let mut dirs = fs::DirBuilder::new();
        dirs.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dirs.mode(0o700);
        }
        dirs.create(&root)?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join("login.lock"))?;
        lock.try_lock()
            .context("another login is updating the saved connection")?;
        let previous = Saved::load(&root)?;
        let master = self
            .connection
            .master
            .or_else(|| previous.as_ref().map(|s| s.master.clone()))
            .unwrap_or_else(|| "ssh://127.0.0.1:7331".into());
        let address = socket(&master)?;
        let same = previous.filter(|s| socket(&s.master).is_ok_and(|a| a == address));
        let (identity, key) = if let Some(path) = self
            .identity
            .or_else(|| same.as_ref().map(|s| s.identity.clone()))
        {
            let key = ssh::read_key(&path)?;
            (fs::canonicalize(path)?, key)
        } else {
            let path = root.join("id_ed25519");
            let key = keys::load_or_generate(&path)?;
            (path, key)
        };
        let host_key = if let Some(pin) = self.host_key.or_else(|| same.map(|s| s.host_key)) {
            pin
        } else {
            let pin = ssh::discover(&address)
                .await
                .map_err(|error| diagnostic(tonic::Status::unavailable(format!("{error:#}"))))?;
            if !io::stdin().is_terminal() || self.json {
                bail!(
                    "verify the Master's SSH fingerprint and retry with --host-key {pin}; add {} to authorized_keys",
                    key.public_key().to_openssh()?
                );
            }
            eprint!(
                "Master {} SSH fingerprint {}\nMatches the Master log? [yes/no] ",
                text(&master),
                pin
            );
            io::stderr().flush()?;
            let mut reply = String::new();
            io::stdin().read_line(&mut reply)?;
            ensure!(reply.trim() == "yes", "SSH host key not confirmed");
            pin
        };
        let target = ssh::Target::new(address, key, host_key.clone())?;
        let limit =
            ResponseLimit::new(self.connection.response_bytes).context("invalid response bytes")?;
        let client = Client::new(target.channel(), limit);
        let project = self.project;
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
        let saved = Saved {
            master,
            project,
            host_key,
            identity,
        };
        saved.save(&root)?;
        if self.json {
            json(
                &mut io::stdout().lock(),
                serde_json::json!({"master":saved.master,"project":saved.project}),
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
