mod artifact;
mod connect;
mod daemon;
mod init;
mod keys;
mod logging;
mod login;
mod master;
mod project;
mod session;
mod slave;
mod status;
mod task;
mod web;

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};

/// Coordinate stateless agents around a shared project.
#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Prepare local shared storage and print an artifact for the Master configuration.
    #[command(subcommand)]
    Artifact(artifact::Command),
    /// Validate a Master configuration, SSH keys and initial artifacts offline.
    Check(master::Check),
    /// Initialize a local Master, RBAC access policy, Slave config, and SSH keys in one command.
    Init(init::Init),
    /// Verify and save a connection, or switch the saved project.
    Login(login::Login),
    /// Recover local project state and serve the Master.
    Master(master::MasterFile),
    /// Discover configured projects accessible to the saved login.
    #[command(subcommand)]
    Project(project::Command),
    /// Run a persistent NDJSON command session reusing authenticated SSH+gRPC connections.
    Session,
    /// Run one enrolled Slave and wait for assignments from the Master until stopped.
    Slave(slave::Slave),
    /// Read live task progress for one project.
    Status(status::Status),
    /// Review and administer project tasks.
    #[command(subcommand)]
    Task(task::Command),
    /// Forward the authenticated Web UI to this machine.
    Web(web::Web),
}

impl Command {
    fn wants_json(&self) -> bool {
        match self {
            Self::Check(c) => c.json,
            Self::Init(i) => i.json,
            Self::Login(login) => login.json,
            Self::Status(s) => s.wants_json(),
            Self::Task(t) => t.wants_json(),
            Self::Artifact(a) => a.wants_json(),
            Self::Project(p) => p.wants_json(),
            Self::Master(_) | Self::Session | Self::Slave(_) | Self::Web(_) => false,
        }
    }
}

pub fn run() -> Result<std::process::ExitCode> {
    let command = Cli::parse().command;
    let machine = command.wants_json();
    let result: Result<std::process::ExitCode> = match command {
        Command::Check(command) => command
            .file
            .check(command.json)
            .map(|()| std::process::ExitCode::SUCCESS),
        Command::Init(command) => command.run().map(|()| std::process::ExitCode::SUCCESS),
        Command::Login(command) => tokio::runtime::Runtime::new()?
            .block_on(command.run())
            .map(|()| std::process::ExitCode::SUCCESS),
        Command::Master(command) => command.run(),
        Command::Project(command) => tokio::runtime::Runtime::new()?
            .block_on(command.run())
            .map(|()| std::process::ExitCode::SUCCESS),
        Command::Session => tokio::runtime::Runtime::new()?
            .block_on(session::run())
            .map(|()| std::process::ExitCode::SUCCESS),
        Command::Artifact(command) => tokio::runtime::Runtime::new()?.block_on(command.run()),
        Command::Web(command) => tokio::runtime::Runtime::new()?
            .block_on(command.run())
            .map(|()| std::process::ExitCode::SUCCESS),
        Command::Slave(command) => logging::run(command.run()),
        Command::Status(command) => tokio::runtime::Runtime::new()?
            .block_on(command.run())
            .map(|()| std::process::ExitCode::SUCCESS),
        Command::Task(command) => tokio::runtime::Runtime::new()?
            .block_on(command.run())
            .map(|()| std::process::ExitCode::SUCCESS),
    };
    match result {
        Ok(code) => Ok(code),
        Err(error) if machine => {
            let payload = connect::format_json_error(&error);
            let _ = serde_json::to_writer(std::io::stderr().lock(), &payload);
            eprintln!();
            Ok(std::process::ExitCode::FAILURE)
        }
        Err(error) => Err(error),
    }
}

pub(super) async fn execute_session_argv(argv: &[String]) -> (i32, String) {
    let args = std::iter::once("swarmit").chain(argv.iter().map(String::as_str));
    let parsed = match Cli::try_parse_from(args) {
        Ok(cli) => cli.command,
        Err(err) => return (2, err.to_string()),
    };
    let machine = parsed.wants_json();
    let result: Result<()> = match parsed {
        Command::Status(command) => command.run().await,
        Command::Task(command) => command.run().await,
        Command::Project(command) => command.run().await,
        Command::Artifact(command) => match command.run().await {
            Ok(code) if code == std::process::ExitCode::SUCCESS => Ok(()),
            Ok(_) => Err(anyhow::anyhow!("artifact command failed")),
            Err(err) => Err(err),
        },
        _ => Err(anyhow::anyhow!(
            "subcommand is not supported inside a persistent session"
        )),
    };
    match result {
        Ok(()) => (0, String::new()),
        Err(error) if machine => {
            let payload = connect::format_json_error(&error);
            (1, format!("{payload}\n"))
        }
        Err(error) => (1, format!("swarmit: {error:#}\n")),
    }
}

fn request_file(path: &std::path::Path, field: &str) -> Result<Vec<u8>> {
    use std::{
        fs::File,
        io::{self, Read},
        path::Path,
    };
    use swarmit::service::MAX_REQUEST_BYTES;

    if path == Path::new("-")
        && let Some(bytes) = session::stdin_override()
    {
        ensure!(
            bytes.len() <= MAX_REQUEST_BYTES,
            "{field} exceeds the {MAX_REQUEST_BYTES} byte gRPC limit"
        );
        return Ok(bytes);
    }

    let input: Box<dyn Read> = if path == Path::new("-") {
        Box::new(io::stdin().lock())
    } else {
        Box::new(File::open(path).with_context(|| format!("cannot open {field} file"))?)
    };
    let mut bytes = vec![];
    input
        .take(MAX_REQUEST_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .with_context(|| format!("cannot read {field}"))?;
    ensure!(
        bytes.len() <= MAX_REQUEST_BYTES,
        "{field} exceeds the {MAX_REQUEST_BYTES} byte gRPC limit"
    );
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn command_tree_is_consistent() {
        Cli::command().debug_assert();
    }
}
