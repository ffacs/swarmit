use super::{GRPC, WEB};
use crate::{
    access::{Authority, Credential},
    service::Master,
};
use anyhow::{Context, Result};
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
    sync::{Notify, oneshot, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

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
    let mut sessions = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            Some(result) = sessions.join_next() => {
                result.context("SSH session failed")?;
            }
            incoming = listener.accept(), if sessions.len() < 1024 => {
                let (socket, _) = match incoming {
                    Ok(pair) => pair,
                    Err(error) => {
                        tracing::warn!(%error, "cannot accept SSH connection");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let config = config.clone();
                let services = services.clone();
                sessions.spawn(async move {
                    let _ = socket.set_nodelay(true);
                    if let Err(error) = connection(config, socket, services).await {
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
            Ok(Some(result)) => result.context("SSH session failed")?,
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
