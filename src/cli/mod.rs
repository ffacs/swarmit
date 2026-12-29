mod connect;
mod task;
mod token;

use anyhow::Result;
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
    /// Review and administer project tasks.
    #[command(subcommand)]
    Task(task::Command),
    /// Prepare bearer credentials for the Master's access list.
    #[command(subcommand)]
    Token(token::Command),
}

pub fn run() -> Result<()> {
    match Cli::parse().command {
        Command::Token(command) => command.run(),
        Command::Task(command) => tokio::runtime::Runtime::new()?.block_on(command.run()),
    }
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
