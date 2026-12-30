//! Reopen by name so an operator can atomically replace the access list.
//! Process one notification at a time to keep slow reads in order.
use anyhow::{Context, Result};
use swarmit::access::Authority;
use tokio::signal::unix::Signal;
use tokio_util::sync::CancellationToken;

use super::config::{AccessSource, read_access, read_access_policy};

pub(super) async fn run(
    mut hangup: Signal,
    source: AccessSource,
    authority: Authority,
    stop: CancellationToken,
) -> Result<()> {
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            event = hangup.recv() => event.context("access reload listener stopped")?,
        }
        let is_policy = matches!(source, AccessSource::Policy(_));
        let source = source.clone();
        let authority = authority.clone();
        let result = tokio::task::spawn_blocking(move || -> Result<()> {
            match source {
                AccessSource::Keys(path) => {
                    let bytes = read_access(&path)?;
                    authority.replace_keys(&bytes)?;
                }
                AccessSource::Policy(path) => {
                    let bytes = read_access_policy(&path)?;
                    authority.replace(&bytes)?;
                }
            }
            Ok(())
        })
        .await
        .context("access reload task failed")?;
        match (is_policy, result) {
            (false, Ok(())) => tracing::info!("SSH keys reloaded"),
            (true, Ok(())) => tracing::info!("access policy reloaded"),
            (false, Err(error)) => {
                tracing::warn!(error=%format_args!("{error:#}"), "SSH key reload failed, keeping previous list")
            }
            (true, Err(error)) => {
                tracing::warn!(error=%format_args!("{error:#}"), "access policy reload failed, keeping previous list")
            }
        }
    }
}
