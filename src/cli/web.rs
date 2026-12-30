use anyhow::{Context, Result};
use clap::Args;
use std::{
    io::{self, Write},
    net::Ipv4Addr,
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, copy},
    net::TcpListener,
    task::JoinSet,
};

#[derive(Args)]
pub struct Web {
    /// Local loopback port. Use 0 to choose a free port.
    #[arg(long, default_value_t = 7330)]
    port: u16,
    /// Open a different project without changing the saved login.
    #[arg(long)]
    project: Option<String>,
}

impl Web {
    pub async fn run(self) -> Result<()> {
        let (target, project) = super::login::saved_target(None, self.project)?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, self.port))
            .await
            .context("cannot bind local Web listener")?;
        // Check authentication and that Web is enabled before advertising a URL.
        drop(target.web().await.context("cannot open SSH Web channel")?);
        let mut url = url::Url::parse(&format!("http://{}/", listener.local_addr()?))?;
        url.query_pairs_mut().append_pair("project", &project);
        writeln!(io::stdout().lock(), "{url}")?;
        let signal = super::daemon::stop_signal()?;
        tokio::pin!(signal);
        let mut jobs = JoinSet::new();
        loop {
            tokio::select! {
                _ = &mut signal => return Ok(()),
                Some(result) = jobs.join_next() => { result?; }
                accepted = listener.accept(), if jobs.len() < 32 => {
                    let (mut socket, _) = match accepted {
                        Ok(pair) => pair,
                        Err(error) => {
                            eprintln!("cannot accept local Web connection  {error}");
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    };
                    let target = target.clone();
                    jobs.spawn(async move {
                        let channel = match target.web().await {
                            Ok(web) => web,
                            Err(error) => {
                                eprintln!("SSH Web connection failed  {error:#}");
                                return;
                            }
                        };
                        // Server EOF releases the slot even if an idle browser
                        // keeps its write half open. A client EOF still allows a reply.
                        let (mut browser, mut reply) = socket.split();
                        let (mut server, mut request) = tokio::io::split(channel);
                        let response = copy(&mut server, &mut reply);
                        tokio::pin!(response);
                        tokio::select! {
                            _ = &mut response => {}
                            result = copy(&mut browser, &mut request) => {
                                if result.is_ok() && request.shutdown().await.is_ok() {
                                    let _ = response.await;
                                }
                            }
                        }
                    });
                }
            }
        }
    }
}
