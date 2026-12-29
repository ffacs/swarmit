mod cli;

use std::process::ExitCode;

fn main() -> ExitCode {
    match cli::run() {
        Ok(code) => code,
        Err(error) => {
            eprintln!("swarmit: {error:#}");
            ExitCode::FAILURE
        }
    }
}
