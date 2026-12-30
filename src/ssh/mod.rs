//! Single-purpose SSH transport. Channel destinations select an in-process
//! service; the server never dials addresses supplied by a client.
use anyhow::{Context, Result, bail, ensure};
use hyper_util::rt::TokioIo;
use russh::{
    ChannelStream, client,
    keys::{
        Algorithm, HashAlg, PrivateKey, PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate,
        ssh_key::{Fingerprint, private::Ed25519Keypair},
    },
};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::time::timeout;
use tonic::transport::{Channel, Endpoint};

mod server;
pub use server::serve;

const GRPC: u32 = 7331;
const WEB: u32 = 7330;
const CONNECT: Duration = Duration::from_secs(12);

pub fn fingerprint(key: &PublicKey) -> String {
    key.fingerprint(HashAlg::Sha256).to_string()
}

pub fn generate() -> Result<PrivateKey> {
    let mut seed = [0; 32];
    getrandom::fill(&mut seed).context("cannot generate SSH key")?;
    Ok(Ed25519Keypair::from_seed(&seed).into())
}

pub fn read_key(path: &Path) -> Result<PrivateKey> {
    let meta = path
        .symlink_metadata()
        .context("cannot read SSH private key")?;
    ensure!(meta.is_file(), "expected a regular SSH private key file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(
            meta.permissions().mode() & 0o077 == 0,
            "SSH private key must be private (chmod 600)"
        );
    }
    let key = PrivateKey::read_openssh_file(path)
        .map_err(|_| anyhow::anyhow!("invalid SSH private key"))?;
    ensure!(
        key.algorithm() == Algorithm::Ed25519 && !key.is_encrypted(),
        "expected an unencrypted Ed25519 private key"
    );
    Ok(key)
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct Rejected(String);

struct Verify(String);
impl client::Handler for Verify {
    type Error = anyhow::Error;
    async fn check_server_key(&mut self, key: &PublicKeyOrCertificate) -> Result<bool> {
        let PublicKeyOrCertificate::PublicKey { key, .. } = key else {
            bail!("expected an SSH host key")
        };
        let actual = fingerprint(key);
        ensure!(
            actual == self.0,
            Rejected(format!("Master SSH host key mismatch (received {actual})"))
        );
        Ok(true)
    }
}

/// Read a fingerprint for out-of-band verification. No user authentication
/// or application data is sent during discovery.
pub async fn discover(address: &str) -> Result<String> {
    struct Discover(Option<tokio::sync::oneshot::Sender<String>>);
    impl client::Handler for Discover {
        type Error = anyhow::Error;
        async fn check_server_key(&mut self, key: &PublicKeyOrCertificate) -> Result<bool> {
            if let (Some(tx), PublicKeyOrCertificate::PublicKey { key, .. }) = (self.0.take(), key)
            {
                let _ = tx.send(fingerprint(key));
            }
            Ok(false)
        }
    }
    let (tx, rx) = tokio::sync::oneshot::channel();
    let result = timeout(
        CONNECT,
        client::connect(
            Arc::new(client::Config::default()),
            address,
            Discover(Some(tx)),
        ),
    )
    .await?;
    match rx.await {
        Ok(pin) => Ok(pin),
        Err(_) => {
            result?;
            bail!("missing SSH host key")
        }
    }
}

#[derive(Clone)]
pub struct Target {
    address: String,
    key: Arc<PrivateKey>,
    host_key: String,
    web_session: Arc<tokio::sync::Mutex<Option<Arc<client::Handle<Verify>>>>>,
}
impl Target {
    pub fn new(address: String, key: PrivateKey, host_key: String) -> Result<Self> {
        ensure!(
            matches!(host_key.parse(), Ok(Fingerprint::Sha256(_))),
            "expected Master host key fingerprint SHA256:..."
        );
        Ok(Self {
            address,
            key: Arc::new(key),
            host_key,
            web_session: Arc::default(),
        })
    }

    async fn authenticate(&self) -> Result<client::Handle<Verify>> {
        timeout(CONNECT, async {
            let mut config = client::Config::default();
            config.nodelay = true;
            config.keepalive_interval = Some(Duration::from_secs(30));
            let mut session = client::connect(
                Arc::new(config),
                self.address.as_str(),
                Verify(self.host_key.clone()),
            )
            .await?;
            let auth = session
                .authenticate_publickey(
                    "swarmit",
                    PrivateKeyWithHashAlg::new(self.key.clone(), None),
                )
                .await?;
            if !auth.success() {
                return Err(Rejected(format!(
                    "SSH authentication rejected. Add {} to the Master's authorized_keys",
                    self.key.public_key().to_openssh()?
                ))
                .into());
            }
            Ok(session)
        })
        .await
        .context("SSH connection timed out")?
    }

    async fn open(
        session: &client::Handle<Verify>,
        port: u32,
    ) -> Result<ChannelStream<client::Msg>> {
        let channel = timeout(
            CONNECT,
            session.channel_open_direct_tcpip("127.0.0.1", port, "127.0.0.1", 0),
        )
        .await
        .context("SSH channel timed out")??;
        Ok(channel.into_stream())
    }

    /// Browser connections share a single verified SSH session. Only the
    /// handshake is serialized, so a download never blocks a dashboard poll.
    pub async fn web(&self) -> Result<ChannelStream<client::Msg>> {
        let mut retried = false;
        loop {
            let mut cached = self.web_session.lock().await;
            let (session, reused) = match cached.as_ref() {
                Some(session) if !session.is_closed() => (session.clone(), true),
                _ => {
                    let session = Arc::new(self.authenticate().await?);
                    *cached = Some(session.clone());
                    (session, false)
                }
            };
            drop(cached);
            let error = match Self::open(&session, WEB).await {
                Ok(channel) => return Ok(channel),
                Err(error) => error,
            };
            if matches!(
                error.downcast_ref(),
                Some(russh::Error::ChannelOpenFailure(_))
            ) {
                return Err(error);
            }
            // A silent disconnect can precede is_closed(). Only evict the
            // failed session, and retry before any HTTP bytes were forwarded.
            self.web_session
                .lock()
                .await
                .take_if(|s| Arc::ptr_eq(s, &session));
            if !reused || retried {
                return Err(error);
            }
            retried = true;
        }
    }

    async fn grpc(&self) -> Result<ChannelStream<client::Msg>> {
        Self::open(&self.authenticate().await?, GRPC).await
    }

    fn endpoint() -> Endpoint {
        Endpoint::from_static("http://localhost")
            .http2_adaptive_window(true)
            .http2_keep_alive_interval(Duration::from_secs(30))
            .keep_alive_timeout(Duration::from_secs(10))
    }

    fn connector(
        &self,
    ) -> impl tower::Service<
        tonic::transport::Uri,
        Response = TokioIo<ChannelStream<client::Msg>>,
        Error = Box<dyn std::error::Error + Send + Sync>,
        Future: Send,
    >
    + Clone
    + Send
    + 'static
    + use<> {
        let target = self.clone();
        tower::service_fn(move |_| {
            let target = target.clone();
            async move {
                target
                    .grpc()
                    .await
                    .map(TokioIo::new)
                    .map_err(anyhow::Error::reallocate_into_boxed_dyn_error_without_backtrace)
            }
        })
    }

    pub async fn connect(&self) -> Result<Channel> {
        Ok(Self::endpoint()
            .connect_with_connector(self.connector())
            .await?)
    }

    /// Tonic can reconnect after a network outage. Each new transport
    /// performs a complete handshake against the same pinned host key.
    pub fn channel(&self) -> Channel {
        Self::endpoint().connect_with_connector_lazy(self.connector())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        access::{Authority, Gateway},
        service::{DEFAULT_RESPONSE_BYTES, Master},
        store::Store,
        writer::Writer,
    };
    use tokio_util::sync::CancellationToken;

    async fn with_server(check: impl AsyncFnOnce(Target, Authority)) {
        let key = generate().unwrap();
        let host = generate().unwrap();
        let keys = key.public_key().to_openssh().unwrap();
        let authority = Authority::from_keys(["project".to_owned()], keys.as_bytes()).unwrap();
        let (writer, thread) = Writer::start(|| Store::open(":memory:")).await.unwrap();
        let gateway = Gateway::new(writer, authority.clone());
        let web = crate::web::router(gateway.clone(), DEFAULT_RESPONSE_BYTES);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = Target::new(
            listener.local_addr().unwrap().to_string(),
            key,
            fingerprint(host.public_key()),
        )
        .unwrap();
        let stop = CancellationToken::new();
        let job = tokio::spawn(serve(
            listener,
            host,
            Master::new(gateway),
            Some(web),
            stop.clone(),
        ));
        check(target, authority).await;
        stop.cancel();
        job.await.unwrap().unwrap();
        thread.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn web_reclaims_idle_keep_alives_and_resets_the_timer_on_each_request() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

        async fn advance(seconds: u64) {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(seconds)).await;
            tokio::time::resume();
        }

        with_server(async |target, _| {
            let mut stream = BufReader::new(target.web().await.unwrap());
            for _ in 0..3 {
                stream
                    .write_all(b"HEAD / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    .await
                    .unwrap();
                let mut headers = String::new();
                timeout(Duration::from_secs(3), async {
                    while !headers.ends_with("\r\n\r\n") {
                        assert_ne!(stream.read_line(&mut headers).await.unwrap(), 0);
                    }
                })
                .await
                .unwrap();
                assert!(headers.starts_with("HTTP/1.1 200 "), "{headers}");
                advance(20).await;
            }
            advance(11).await;
            let eof = timeout(Duration::from_secs(3), stream.read(&mut [0]))
                .await
                .unwrap();
            assert_eq!(eof.unwrap(), 0);
        })
        .await;
    }

    #[tokio::test]
    async fn verified_channels_share_the_host_and_are_limited_to_swarmit_services() {
        with_server(async |target, authority| {
            timeout(Duration::from_secs(6), async {
                let session = target.authenticate().await.unwrap();
                assert!(session.channel_open_session().await.is_err());
                assert!(
                    session
                        .channel_open_direct_tcpip("127.0.0.1", 22, "127.0.0.1", 0)
                        .await
                        .is_err()
                );
                assert!(
                    session
                        .channel_open_direct_tcpip("localhost", WEB, "127.0.0.1", 0)
                        .await
                        .is_err()
                );
                let _grpc = Target::open(&session, GRPC).await.unwrap();
                let _web = Target::open(&session, WEB).await.unwrap();
                let _first = target.web().await.unwrap();
                let active = target.web_session.lock().await.clone().unwrap();
                let _second = target.web().await.unwrap();
                assert!(Arc::ptr_eq(
                    &active,
                    target.web_session.lock().await.as_ref().unwrap()
                ));
                authority.replace_keys(b"").unwrap();
                while !active.is_closed() || !session.is_closed() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert!(target.web().await.is_err());
            })
            .await
            .unwrap();
        })
        .await;
    }
}
