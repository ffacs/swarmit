use super::{GRPC, WEB};
use crate::{
    access::{Authority, Credential},
    service::Master,
};
use anyhow::Result;
use axum::{Extension, Router};
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use russh::{
    Channel, Disconnect, MethodKind,
    keys::PrivateKey,
    server::{self, Auth, Msg, VerifiedPublicKey},
};
use std::{sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

const MAX_SESSIONS: usize = 1024;
const MAX_PRE_AUTH_SESSIONS: usize = 64;

#[derive(Clone)]
struct Services {
    master: Master,
    web: Option<Router>,
    authority: Authority,
    stop: CancellationToken,
}

struct Session {
    services: Services,
    verified: Option<Credential>,
    authenticated: Option<oneshot::Sender<Credential>>,
    channels: JoinSet<()>,
    drain: watch::Sender<()>,
}

impl server::Handler for Session {
    type Error = russh::Error;
    async fn auth_publickey(
        &mut self,
        _user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<Auth, Self::Error> {
        let credential = Credential::from_key(key.public_key);
        if !self.services.authority.contains(&credential) {
            return Ok(Auth::reject());
        }
        self.verified = Some(credential.clone());
        if let Some(tx) = self.authenticated.take() {
            let _ = tx.send(credential);
        }
        Ok(Auth::Accept)
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        channel: Channel<Msg>,
        host: &str,
        port: u32,
        _origin: &str,
        _origin_port: u32,
        reply: server::ChannelOpenHandle,
        _session: &mut server::Session,
    ) -> Result<(), Self::Error> {
        let Some(key) = self.verified.clone() else {
            return Ok(());
        };
        if host != "127.0.0.1"
            || self.services.stop.is_cancelled()
            || !self.services.authority.contains(&key)
        {
            return Ok(());
        }
        while self.channels.try_join_next().is_some() {}
        let mut drain = self.drain.subscribe();
        match port {
            GRPC => {
                let service = tower::ServiceBuilder::new()
                    .layer(Extension(key))
                    .service(self.services.master.clone().grpc_service());
                reply.accept().await;
                let connection = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .timer(TokioTimer::new())
                    .keep_alive_interval(Duration::from_secs(30))
                    .keep_alive_timeout(Duration::from_secs(10))
                    .max_concurrent_streams(64)
                    .adaptive_window(true)
                    .max_frame_size(64 * 1024)
                    .serve_connection(
                        TokioIo::new(channel.into_stream()),
                        TowerToHyperService::new(service),
                    );
                self.channels.spawn(async move {
                    tokio::pin!(connection);
                    tokio::select! {
                        _ = &mut connection => return,
                        _ = drain.changed() => connection.as_mut().graceful_shutdown(),
                    }
                    let _ = connection.await;
                });
            }
            WEB if let Some(app) = self.services.web.clone() => {
                const IDLE: Duration = Duration::from_secs(30);
                reply.accept().await;
                let activity = Arc::new(Notify::new());
                let requests = activity.clone();
                let service = tower::ServiceBuilder::new()
                    .layer(Extension(key))
                    .map_request(move |request| {
                        requests.notify_one();
                        request
                    })
                    .service(app);
                let connection = hyper::server::conn::http1::Builder::new()
                    .timer(TokioTimer::new())
                    .header_read_timeout(IDLE)
                    .serve_connection(
                        TokioIo::new(channel.into_stream()),
                        TowerToHyperService::new(service),
                    );
                self.channels.spawn(async move {
                    tokio::pin!(connection);
                    // Hyper may wait for the next byte before starting its
                    // header timer. Retire idle keep-alives between requests
                    // while letting an active response finish.
                    loop {
                        tokio::select! {
                            _ = &mut connection => return,
                            _ = drain.changed() => break,
                            _ = activity.notified() => continue,
                            _ = tokio::time::sleep(IDLE) => break,
                        }
                    }
                    connection.as_mut().graceful_shutdown();
                    let _ = connection.await;
                });
            }
            // Dropping the reply rejects all other forwarding destinations.
            _ => {}
        }
        Ok(())
    }
}

async fn connection(
    config: Arc<server::Config>,
    socket: tokio::net::TcpStream,
    services: Services,
    pre_auth: OwnedSemaphorePermit,
) -> Result<()> {
    let authority = services.authority.clone();
    let stop = services.stop.clone();
    let mut changes = authority.changes();
    let (tx, rx) = oneshot::channel();
    let (drain, _) = watch::channel(());
    let handler = Session {
        services,
        verified: None,
        authenticated: Some(tx),
        channels: JoinSet::new(),
        drain: drain.clone(),
    };
    // Limit the whole unauthenticated handshake, including reading the
    // peer's identification. Dropping the session closes all its channels.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let handshake =
        tokio::time::timeout_at(deadline, server::start_stream(config, socket, handler));
    let (handle, session) = tokio::select! {
        result = handshake => result??,
        _ = stop.cancelled() => return Ok(()),
    };
    tokio::pin!(session);
    let key = tokio::select! {
        result = &mut session => return result.map_err(Into::into),
        key = rx => key?,
        _ = stop.cancelled() => return Ok(()),
        _ = tokio::time::sleep_until(deadline) => return Ok(()),
    };
    drop(pre_auth);
    // Keep polling SSH while Hyper finishes admitted requests. Queue the
    // disconnect behind their response data, then let russh flush the socket.
    let disconnect = async {
        stop.cancelled().await;
        drain.send_replace(());
        drain.closed().await;
        handle
            .disconnect(
                Disconnect::ByApplication,
                "Master stopping".into(),
                String::new(),
            )
            .await
    };
    tokio::pin!(disconnect);
    while authority.contains(&key) {
        tokio::select! {
            result = &mut session => return result.map_err(Into::into),
            changed = changes.changed() => changed?,
            _ = &mut disconnect => return session.await.map_err(Into::into),
        }
    }
    Ok(())
}

pub async fn serve(
    listener: TcpListener,
    host_key: PrivateKey,
    master: Master,
    web: Option<Router>,
    stop: CancellationToken,
) -> Result<()> {
    let mut config = server::Config::default();
    config.keys.push(host_key);
    config.methods = (&[MethodKind::PublicKey][..]).into();
    config.max_channels = 32;
    config.max_auth_attempts = 4;
    config.auth_rejection_time_initial = Some(Duration::ZERO);
    config.auth_rejection_time = Duration::from_millis(300);
    config.keepalive_interval = Some(Duration::from_secs(30));
    let config = Arc::new(config);
    let services = Services {
        authority: master.authority(),
        master: master.with_shutdown(stop.clone()),
        web,
        stop: stop.clone(),
    };
    let pre_auth = Arc::new(Semaphore::new(MAX_PRE_AUTH_SESSIONS));
    let mut sessions = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            Some(result) = sessions.join_next() => {
                if let Err(error) = result {
                    tracing::error!(%error, "SSH session task failed");
                }
            }
            incoming = listener.accept(), if sessions.len() < MAX_SESSIONS => {
                let (socket, _) = match incoming {
                    Ok(pair) => pair,
                    Err(error) => {
                        tracing::warn!(%error, "cannot accept SSH connection");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let Ok(permit) = pre_auth.clone().try_acquire_owned() else {
                    tracing::warn!("too many unauthenticated SSH handshakes; dropping connection");
                    drop(socket);
                    continue;
                };
                let config = config.clone();
                let services = services.clone();
                sessions.spawn(async move {
                    let _ = socket.set_nodelay(true);
                    if let Err(error) = connection(config, socket, services, permit).await {
                        tracing::debug!(%error, "SSH connection ended");
                    }
                });
            }
        }
    }
    drop(listener);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !sessions.is_empty() {
        match tokio::time::timeout_at(deadline, sessions.join_next()).await {
            Ok(Some(result)) => {
                if let Err(error) = result {
                    tracing::error!(%error, "SSH session task failed during shutdown");
                }
            }
            Ok(None) => break,
            Err(_) => {
                tracing::warn!("closing remaining SSH sessions");
                sessions.shutdown().await;
                break;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        access::{Authority, Gateway},
        store::Store,
        writer::Writer,
    };
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn unauthenticated_burst_is_capped_without_blocking_existing_sessions() {
        let client_key = crate::ssh::generate().unwrap();
        let host_key = crate::ssh::generate().unwrap();
        let host_fp = crate::ssh::fingerprint(host_key.public_key());
        let authorized = client_key.public_key().to_openssh().unwrap();
        let (writer, thread) = Writer::start(|| Store::open(":memory:")).await.unwrap();
        let authority = Authority::from_keys(["demo".into()], authorized.as_bytes()).unwrap();
        let master = Master::new(Gateway::new(writer, authority));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let server = tokio::spawn(serve(listener, host_key, master, None, stop.clone()));

        // Establish one authenticated session first (releases its pre-auth permit).
        let target = crate::ssh::Target::new(addr.to_string(), client_key, host_fp).unwrap();
        let channel = target.connect().await.unwrap();
        let mut rpc = crate::service::grpc_client(channel);

        // Fill all MAX_PRE_AUTH_SESSIONS slots with silent TCP sockets.
        let mut silent = Vec::with_capacity(MAX_PRE_AUTH_SESSIONS);
        for _ in 0..MAX_PRE_AUTH_SESSIONS {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            let mut banner = [0u8; 8];
            s.read_exact(&mut banner).await.unwrap();
            silent.push(s);
        }

        // Next unauthenticated connection is dropped immediately without hanging.
        let mut overflow = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(2), overflow.read(&mut buf))
            .await
            .expect("overflow connection closed promptly")
            .unwrap();
        assert_eq!(n, 0);

        // Existing authenticated session continues serving RPCs normally.
        let status = rpc
            .get_project_status(crate::rpc::GetProjectStatusRequest {
                project_id: "demo".into(),
                request_id: "ok-1".into(),
                current_only: false,
                since: None,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(status.project_id, "demo");

        drop(silent);
        stop.cancel();
        server.await.unwrap().unwrap();
        thread.shutdown().await.unwrap();
    }
}
