//! Reopen by name so an operator can atomically replace the access list.
//! Process one notification at a time to keep slow reads in order.
use std::path::PathBuf;

use anyhow::{Context, Result};
use swarmit::access::Authority;
use tokio::signal::unix::Signal;
use tokio_util::sync::CancellationToken;

use super::config::read_access;

pub(super) async fn run(
    mut hangup: Signal,
    path: PathBuf,
    authority: Authority,
    stop: CancellationToken,
) -> Result<()> {
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            event = hangup.recv() => event.context("access reload listener stopped")?,
        }
        let path = path.clone();
        let authority = authority.clone();
        let result = tokio::task::spawn_blocking(move || -> Result<()> {
            let bytes = read_access(&path)?;
            authority.replace_keys(&bytes)?;
            Ok(())
        })
        .await
        .context("access reload task failed")?;
        match result {
            Ok(()) => tracing::info!("SSH keys reloaded"),
            Err(error) => {
                tracing::warn!(error=%format_args!("{error:#}"), "SSH key reload failed, keeping previous list")
            }
        }
    }
}
