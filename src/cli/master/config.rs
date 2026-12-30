//! Validate operator input before opening the live database. Relative
//! paths are relative to the configuration file, including executable
//! paths with a directory component. Agent arguments remain literal.
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, anyhow, ensure};
use clap::Args;
use rustls_pki_types::{CertificateDer, pem::PemObject};
use serde::Deserialize;
use swarmit::{
    ConfigObject,
    access::Authority,
    artifact::Shared,
    process::Process,
    service::{DEFAULT_RESPONSE_BYTES, ResponseLimit},
    store::{Artifact, LeasePolicy, Store},
};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Identity, Server, ServerTlsConfig};

use crate::cli::{connect::text, daemon};

#[derive(Args)]
pub struct MasterFile {
    /// JSON file describing storage, projects and their agent processes.
    #[arg(long, value_name = "PATH")]
    config: PathBuf,
}

#[derive(Args)]
pub struct Check {
    #[command(flatten)]
    pub file: MasterFile,
    /// Print a machine-readable JSON response.
    #[arg(long)]
    pub json: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    pub state_dir: PathBuf,
    pub access_file: PathBuf,
    pub shared: Option<PathBuf>,
    #[serde(default = "default_grpc")]
    pub grpc: SocketAddr,
    #[serde(default = "default_web")]
    pub web: Option<SocketAddr>,
    pub tls: Option<ConfigObject<Tls>>,
    #[serde(default = "default_response")]
    pub response_bytes: u32,
    #[serde(default = "default_attachment")]
    pub max_attachment_bytes: u64,
    #[serde(default = "default_lease")]
    pub lease_ms: i64,
    #[serde(default = "default_attempts")]
    pub max_attempts: u32,
    pub projects: Vec<ConfigObject<Project>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Tls {
    cert_file: PathBuf,
    key_file: PathBuf,
}

impl Tls {
    fn server(&self, base: &Path) -> Result<Server> {
        let cert_path = daemon::resolve(base, &self.cert_file).context("invalid tls.cert_file")?;
        let key_path = daemon::resolve(base, &self.key_file).context("invalid tls.key_file")?;
        let cert = read_operator_file(&cert_path, "tls.cert_file")?;
        let key = read_operator_file(&key_path, "tls.key_file")?;
        // Tonic checks the key pair. Also reject a server leaf outside its
        // validity interval. Trust anchors and names depend on each client.
        let der = CertificateDer::from_pem_slice(&cert)
            .map_err(|_| anyhow!("invalid gRPC TLS certificate"))?;
        let (rest, leaf) = x509_parser::parse_x509_certificate(&der)
            .map_err(|_| anyhow!("invalid gRPC TLS certificate"))?;
        ensure!(rest.is_empty(), "invalid gRPC TLS certificate");
        ensure!(
            leaf.validity().is_valid(),
            "gRPC TLS certificate is expired or not yet valid"
        );
        let tls = ServerTlsConfig::new()
            .identity(Identity::from_pem(cert, key))
            .timeout(Duration::from_secs(10));
        Server::builder()
            .tls_config(tls)
            .map_err(|_| anyhow!("invalid gRPC TLS certificate or private key"))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Project {
    pub id: String,
    pub maintainer: ConfigObject<Process>,
    #[serde(default = "default_period")]
    pub maintenance_ms: u64,
    #[serde(default)]
    pub artifacts: Vec<ConfigObject<Artifact>>,
}

fn default_grpc() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 7331).into()
}
fn default_web() -> Option<SocketAddr> {
    Some((Ipv4Addr::LOCALHOST, 7330).into())
}
fn default_response() -> u32 {
    DEFAULT_RESPONSE_BYTES.get()
}
fn default_attachment() -> u64 {
    1024 * 1024 * 1024
}
fn default_lease() -> i64 {
    LeasePolicy::default().duration_ms
}
fn default_attempts() -> u32 {
    LeasePolicy::default().max_attempts
}
fn default_period() -> u64 {
    300_000
}

impl MasterFile {
    pub(super) fn load(self) -> Result<(Config, Authority, Server)> {
        let (base, mut config) = daemon::load::<Config>(&self.config)?;
        config.validate_limits()?;
        config.state_dir =
            daemon::resolve(&base, &config.state_dir).context("invalid state_dir")?;
        validate_state_dir(&config.state_dir).context("invalid state_dir")?;
        config.access_file =
            daemon::resolve(&base, &config.access_file).context("invalid access_file")?;
        config.shared = config
            .shared
            .map(|path| daemon::resolve(&base, &path))
            .transpose()
            .context("invalid shared directory")?;

        ensure!(
            !config.projects.is_empty(),
            "configure at least one project"
        );
        let mut ids = HashSet::new();
        for ConfigObject(project) in &mut config.projects {
            ensure!(
                !project.id.trim().is_empty() && ids.insert(project.id.clone()),
                "project IDs must be unique and nonblank"
            );
            let id = text(&project.id);
            ensure!(
                timer_fits(project.maintenance_ms),
                "invalid maintenance_ms for project {id}"
            );
            daemon::resolve_program(&base, &mut project.maintainer.0)
                .with_context(|| format!("invalid Maintainer for project {id}"))?;
            ensure!(
                project.artifacts.is_empty() || config.shared.is_some(),
                "project {id} needs a shared directory for its artifacts"
            );
        }
        let authority = Authority::new(ids, &read_access(&config.access_file)?)?;
        // Construct the exact server we will use before binding a socket
        // or recovering SQLite. No second PEM read or plaintext fallback.
        let server = match &config.tls {
            Some(ConfigObject(tls)) => tls.server(&base)?,
            None => Server::builder(),
        };
        Ok((config, authority, server))
    }

    /// Exercise the same registration and revision checks on an isolated
    /// SQLite database. Never touch the live state, bind a port or run an agent.
    pub fn check(self, machine: bool) -> Result<()> {
        let (config, _, _) = self.load()?;
        let seeds = config.seeds();
        let result = if let Some(root) = &config.shared {
            let shared = Shared::open(root).context("invalid shared directory")?;
            Store::open_shared(
                ":memory:",
                config.policy(),
                &seeds,
                shared,
                &CancellationToken::new(),
            )
        } else {
            Store::open_configured(":memory:", config.policy(), &seeds)
        };
        result
            .context("invalid project artifacts")
            .map_err(|e| anyhow!("{}", text(&format!("{e:#}"))))?;
        let count: usize = seeds.values().map(Vec::len).sum();
        if machine {
            let project_ids: Vec<&String> = seeds.keys().collect();
            let mut out = io::stdout().lock();
            crate::cli::connect::json(
                &mut out,
                serde_json::json!({
                    "valid": true,
                    "projects": seeds.len(),
                    "project_ids": project_ids,
                    "artifacts": count,
                    "grpc": config.grpc.to_string(),
                    "tls": config.tls.is_some(),
                    "web": config.web.map(|addr| format!("http://{addr}")),
                }),
            )?;
            return Ok(());
        }
        writeln!(
            io::stdout().lock(),
            "Configuration valid  projects {}  artifacts {}  gRPC {} ({})  Web {}",
            seeds.len(),
            count,
            config.grpc,
            if config.tls.is_some() {
                "TLS"
            } else {
                "plaintext"
            },
            config
                .web
                .map_or_else(|| "disabled".into(), |addr| format!("http://{addr}")),
        )?;
        Ok(())
    }
}

// Some supported monotonic clocks count nanoseconds in a u64. Reject
// overflow even when validating a deployment from a more permissive host.
fn timer_fits(ms: u64) -> bool {
    ms > 0
        && ms.checked_mul(1_000_000).is_some()
        && Instant::now()
            .checked_add(Duration::from_millis(ms))
            .is_some()
}

// Missing directories can be created on first launch. A dangling link
// or a file in their place cannot, even when followed by missing children.
fn validate_state_dir(path: &Path) -> Result<()> {
    for ancestor in path.ancestors() {
        match fs::symlink_metadata(ancestor) {
            Ok(_) => {
                ensure!(ancestor.is_dir(), "expected a directory");
                break;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

impl Config {
    fn validate_limits(&self) -> Result<()> {
        ensure!(
            self.tls.is_some() || self.grpc.ip().is_loopback(),
            "plaintext gRPC requires a loopback address"
        );
        if let Some(web) = self.web {
            ensure!(
                web.ip().is_loopback(),
                "Web HTTP requires a loopback address"
            );
            // Keep configurations portable to dual-stack hosts. The IPv6
            // wildcard may also occupy IPv4, including loopback. Normalize
            // IPv4-mapped addresses before comparing individual interfaces.
            let grpc = self.grpc.ip().to_canonical();
            let overlapping =
                web.ip() == grpc || (grpc.is_unspecified() && (grpc.is_ipv6() || web.is_ipv4()));
            ensure!(
                web.port() == 0 || web.port() != self.grpc.port() || !overlapping,
                "Web and gRPC listeners must use distinct addresses"
            );
        }
        ensure!(
            ResponseLimit::new(self.response_bytes).is_some(),
            "response_bytes must be at least 1024"
        );
        ensure!(
            self.max_attachment_bytes <= i64::MAX as u64,
            "max_attachment_bytes exceeds the storage limit"
        );
        let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
        ensure!(
            // The Slave deducts one millisecond for clock truncation.
            self.lease_ms > 1
                && now.checked_add(self.lease_ms).is_some()
                && timer_fits(self.lease_ms as u64),
            "invalid lease_ms, expected at least 2 ms within the clock range"
        );
        ensure!(self.max_attempts > 0, "max_attempts must be positive");
        Ok(())
    }

    pub fn policy(&self) -> LeasePolicy {
        LeasePolicy {
            duration_ms: self.lease_ms,
            max_attempts: self.max_attempts,
        }
    }

    pub fn seeds(&self) -> BTreeMap<String, Vec<Artifact>> {
        self.projects
            .iter()
            .map(|ConfigObject(p)| {
                (
                    p.id.clone(),
                    p.artifacts.iter().map(|a| a.0.clone()).collect(),
                )
            })
            .collect()
    }
}

pub(super) fn read_access(path: &Path) -> Result<Vec<u8>> {
    read_operator_file(path, "access_file")
}

fn read_operator_file(path: &Path, field: &str) -> Result<Vec<u8>> {
    const LIMIT: u64 = 16 * 1024 * 1024;
    let meta = fs::metadata(path).with_context(|| format!("cannot inspect {field}"))?;
    ensure!(meta.is_file(), "expected a regular {field}");
    ensure!(meta.len() <= LIMIT, "{field} exceeds 16 MiB");
    let mut options = fs::File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    let file = options
        .open(path)
        .with_context(|| format!("cannot open {field}"))?;
    ensure!(file.metadata()?.is_file(), "expected a regular {field}");
    let mut bytes = Vec::new();
    file.take(LIMIT + 1)
        .read_to_end(&mut bytes)
        .with_context(|| format!("cannot read {field}"))?;
    ensure!(bytes.len() as u64 <= LIMIT, "{field} exceeds 16 MiB");
    Ok(bytes)
}
