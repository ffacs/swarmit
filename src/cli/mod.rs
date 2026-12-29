mod artifact;
mod connect;
mod daemon;
mod logging;
mod master;
mod requirement;
mod slave;
mod status;
mod task;
mod token;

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
    /// Validate a Master configuration, access list and initial artifacts offline.
    Check(master::MasterFile),
    /// Recover local project state and serve the Master.
    Master(master::MasterFile),
    /// Submit and revise goals or restart failed planning.
    #[command(subcommand)]
    Requirement(requirement::Command),
    /// Run one enrolled Slave until the project completes.
    Slave(slave::Slave),
    /// Read live planning and task progress for one project.
    Status(status::Status),
    /// Review and administer project tasks.
    #[command(subcommand)]
    Task(task::Command),
    /// Prepare bearer credentials for the Master's access list.
    #[command(subcommand)]
    Token(token::Command),
}

pub fn run() -> Result<std::process::ExitCode> {
    match Cli::parse().command {
        Command::Check(command) => command.check(),
        Command::Master(command) => return command.run(),
        Command::Artifact(command) => {
            return tokio::runtime::Runtime::new()?.block_on(command.run());
        }
        Command::Token(command) => command.run(),
        Command::Requirement(command) => tokio::runtime::Runtime::new()?.block_on(command.run()),
        Command::Slave(command) => return logging::run(command.run()),
        Command::Status(command) => tokio::runtime::Runtime::new()?.block_on(command.run()),
        Command::Task(command) => tokio::runtime::Runtime::new()?.block_on(command.run()),
    }?;
    Ok(std::process::ExitCode::SUCCESS)
}

fn request_file(path: &std::path::Path, field: &str) -> Result<Vec<u8>> {
    use std::{
        fs::File,
        io::{self, Read},
        path::Path,
    };
    use swarmit::service::MAX_REQUEST_BYTES;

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
