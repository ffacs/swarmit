//! Bootstrap a local Swarmit Master + RBAC policy + Slave workspace in one command.
use std::{
    fs,
    io::{self, Write},
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use clap::Args;
use serde_json::json;
use swarmit::ssh;

use super::{
    connect::{json, text},
    keys,
};

#[derive(Args)]
pub struct Init {
    /// Directory to initialize with keys, state, shared storage, and configs.
    #[arg(long, value_name = "DIR")]
    dir: PathBuf,
    /// Initial project identifier.
    #[arg(long, default_value = "demo")]
    project: String,
    /// Worker CLI adapter backend to preconfigure (codex, claude, gemini, or noop).
    #[arg(long, default_value = "codex", value_parser = ["codex", "claude", "gemini", "noop"])]
    backend: String,
    /// Master SSH listen address.
    #[arg(long, default_value_t = SocketAddr::from((Ipv4Addr::LOCALHOST, 7331)))]
    ssh: SocketAddr,
    /// Default Slave concurrency slots (1..=64).
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u8).range(1..=64))]
    concurrency: u8,
    /// Path to adapters/swarmit-agent.mjs (auto-detected when omitted).
    #[arg(long, value_name = "PATH")]
    adapter: Option<PathBuf>,
    /// Overwrite existing master.json, slave.json, and access.json (keys are never overwritten).
    #[arg(long)]
    force: bool,
    /// Print a machine-readable JSON summary.
    #[arg(long)]
    pub json: bool,
}

impl Init {
    pub fn run(self) -> Result<()> {
        ensure!(!self.project.trim().is_empty(), "project must not be blank");
        fs::create_dir_all(&self.dir)
            .with_context(|| format!("cannot create {}", text(&self.dir.to_string_lossy())))?;
        let root = self.dir.canonicalize()?;

        let state_dir = root.join("state");
        let keys_dir = root.join("keys");
        let shared_dir = root.join("shared");
        let scratch_dir = root.join("scratch");
        create_private_dir(&state_dir)?;
        create_private_dir(&keys_dir)?;
        fs::create_dir_all(&shared_dir)?;
        fs::create_dir_all(&scratch_dir)?;

        let master_cfg = root.join("master.json");
        let access_cfg = root.join("access.json");
        let slave_cfg = root.join("slave.json");
        if !self.force {
            for path in [&master_cfg, &access_cfg, &slave_cfg] {
                ensure!(
                    !path.exists(),
                    "{} already exists (pass --force to overwrite config files)",
                    text(&path.to_string_lossy())
                );
            }
        }

        let host_key = keys::load_or_generate(&state_dir.join("host_ed25519"))?;
        let admin_key = keys::load_or_generate(&keys_dir.join("admin_ed25519"))?;
        let slave_key = keys::load_or_generate(&keys_dir.join("slave_ed25519"))?;
        let host_fp = ssh::fingerprint(host_key.public_key());

        let (program, base_args) = resolve_adapter(self.adapter.as_deref())?;
        let mut maintainer_args = base_args.clone();
        maintainer_args.extend(["--backend".to_owned(), "noop".to_owned()]);

        let mut worker_args = base_args;
        worker_args.extend(["--backend".to_owned(), self.backend.clone()]);
        let worker_env_prefixes: Vec<&str> = match self.backend.as_str() {
            "codex" => vec!["OPENAI_", "CODEX_"],
            "claude" => vec!["ANTHROPIC_", "CLAUDE_"],
            "gemini" => vec!["GEMINI_", "GOOGLE_"],
            _ => vec![],
        };

        let access_doc = json!({
            "principals": [
                {
                    "id": "admin",
                    "public_key": admin_key.public_key().to_openssh()?,
                    "grants": [{ "project_id": self.project, "role": "admin" }]
                },
                {
                    "id": "slave",
                    "public_key": slave_key.public_key().to_openssh()?,
                    "grants": [{ "project_id": self.project, "role": "slave" }]
                }
            ]
        });

        let master_doc = json!({
            "state_dir": "state",
            "access_policy": "access.json",
            "shared": "shared",
            "ssh": self.ssh.to_string(),
            "web": true,
            "projects": [
                {
                    "id": self.project,
                    "maintainer": {
                        "program": program,
                        "args": maintainer_args,
                        "inherit_common_env": true
                    }
                }
            ]
        });

        let master_url = format!("ssh://{}", self.ssh);
        let slave_doc = json!({
            "master": master_url,
            "project": self.project,
            "host_key": host_fp,
            "identity": "keys/slave_ed25519",
            "shared": "shared",
            "scratch": "scratch",
            "concurrency": self.concurrency,
            "git_metadata": true,
            "stage_ignore": ["__pycache__", ".pytest_cache", ".DS_Store"],
            "worker": {
                "program": program,
                "args": worker_args,
                "inherit_common_env": true,
                "env_prefixes": worker_env_prefixes
            }
        });

        write_pretty_json(&access_cfg, &access_doc)?;
        write_pretty_json(&master_cfg, &master_doc)?;
        write_pretty_json(&slave_cfg, &slave_doc)?;

        let admin_identity = keys_dir.join("admin_ed25519");
        if self.json {
            let mut out = io::stdout().lock();
            return json(
                &mut out,
                json!({
                    "dir": root,
                    "project": self.project,
                    "backend": self.backend,
                    "master_url": master_url,
                    "host_key": host_fp,
                    "master_config": master_cfg,
                    "access_policy": access_cfg,
                    "slave_config": slave_cfg,
                    "admin_identity": admin_identity,
                    "slave_identity": keys_dir.join("slave_ed25519"),
                }),
            );
        }

        let mut out = io::stdout().lock();
        writeln!(out, "Initialized Swarmit workspace in {}", root.display())?;
        writeln!(out, "  Master config : {}", master_cfg.display())?;
        writeln!(
            out,
            "  Access policy : {} (separate admin & slave roles)",
            access_cfg.display()
        )?;
        writeln!(out, "  Slave config  : {}", slave_cfg.display())?;
        writeln!(out, "  Host key      : {host_fp}")?;
        writeln!(out, "\nNext steps:")?;
        writeln!(
            out,
            "  1. Validate : swarmit check --config {}",
            master_cfg.display()
        )?;
        writeln!(
            out,
            "  2. Master   : swarmit master --config {}",
            master_cfg.display()
        )?;
        writeln!(
            out,
            "  3. Slave    : swarmit slave --config {}",
            slave_cfg.display()
        )?;
        writeln!(
            out,
            "  4. Login    : swarmit login --master {master_url} --project {} --host-key {host_fp} --identity {}",
            text(&self.project),
            admin_identity.display()
        )?;
        Ok(())
    }
}

fn create_private_dir(path: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)?;
    Ok(())
}

fn write_pretty_json(path: &Path, value: &serde_json::Value) -> Result<()> {
    let mut buf = serde_json::to_vec_pretty(value)?;
    buf.push(b'\n');
    fs::write(path, buf).with_context(|| format!("cannot write {}", path.display()))
}

fn resolve_adapter(explicit: Option<&Path>) -> Result<(String, Vec<String>)> {
    if let Some(path) = explicit {
        let resolved = path
            .canonicalize()
            .with_context(|| format!("cannot locate adapter at {}", path.display()))?;
        return Ok(("node".into(), vec![resolved.to_string_lossy().into_owned()]));
    }
    if let Ok(cwd) = std::env::current_dir() {
        let local = cwd.join("adapters/swarmit-agent.mjs");
        if local.is_file() {
            let resolved = local.canonicalize()?;
            return Ok(("node".into(), vec![resolved.to_string_lossy().into_owned()]));
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        for ancestor in exe.ancestors().skip(1).take(4) {
            let candidate = ancestor.join("adapters/swarmit-agent.mjs");
            if candidate.is_file() {
                let resolved = candidate.canonicalize()?;
                return Ok(("node".into(), vec![resolved.to_string_lossy().into_owned()]));
            }
        }
    }
    Ok(("node".into(), vec!["adapters/swarmit-agent.mjs".into()]))
}
