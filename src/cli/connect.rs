//! Shared CLI transport. The operator chooses the Master; only the
//! transport adds a credential and the peer decides the caller's role.
use std::{
    borrow::Cow,
    error::Error,
    fs,
    io::{self, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::PathBuf,
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use clap::Args;
use swarmit::service::{self, Client, DEFAULT_RESPONSE_BYTES, GrpcClient, ResponseLimit};
use tonic::{
    Request, Response, Status,
    transport::{Certificate, ClientTlsConfig, Endpoint, Uri},
};

use super::{login, token::TokenFile};

#[derive(Args)]
pub struct Connection {
    #[command(flatten)]
    server: Server,
    #[command(flatten)]
    token: TokenFile,
}

impl Connection {
    pub fn client(self) -> Result<Client> {
        self.server.client(&self.token.read()?)
    }
}

#[derive(Args)]
pub(super) struct Server {
    /// Master gRPC URL (default http://127.0.0.1:7331). HTTP is loopback-only.
    #[arg(long)]
    pub master: Option<String>,
    /// PEM trust anchor for a private HTTPS Master, in place of public roots.
    #[arg(long)]
    pub ca_cert: Option<PathBuf>,
    /// Maximum response bytes. A Slave must match or exceed the Master.
    #[arg(
        long,
        default_value_t = DEFAULT_RESPONSE_BYTES.get(),
        value_parser = clap::value_parser!(u32).range(1024..)
    )]
    response_bytes: u32,
}

impl Server {
    pub fn master(&self) -> &str {
        self.master.as_deref().unwrap_or("http://127.0.0.1:7331")
    }

    pub fn client(&self, token: &str) -> Result<Client> {
        let uri = address(self.master())?;
        // An idle Slave may have only a pending WaitForTask stream. Detect
        // broken connections without issuing application-level requests.
        let mut endpoint = Endpoint::from(uri.clone())
            .connect_timeout(Duration::from_secs(10))
            .http2_keep_alive_interval(Duration::from_secs(30))
            .keep_alive_timeout(Duration::from_secs(10));
        if uri.scheme_str() == Some("https") {
            let tls = ClientTlsConfig::new();
            let tls = match &self.ca_cert {
                Some(path) => tls.ca_certificate(Certificate::from_pem(
                    fs::read(path).context("cannot read CA certificate")?,
                )),
                None => tls.with_webpki_roots(),
            };
            endpoint = endpoint
                .tls_config(tls)
                .context("invalid TLS configuration")?;
        } else {
            ensure!(self.ca_cert.is_none(), "--ca-cert requires an HTTPS Master");
        }
        let limit = ResponseLimit::new(self.response_bytes).context("invalid response limit")?;
        Client::new(endpoint.connect_lazy(), limit, token)
            .map_err(|_| anyhow!("expected one valid bearer token in the file"))
    }
}

pub(super) fn address(value: &str) -> Result<Uri> {
    let uri: Uri = value.parse().context("invalid Master URL")?;
    let host = uri.host().context("expected a Master URL with a host")?;
    let authority = uri.authority().context("missing Master address")?;
    ensure!(
        !host.is_empty()
            && !authority.as_str().contains('@')
            && uri.path() == "/"
            && uri.query().is_none()
            && !value.contains('#'),
        "expected only scheme, host and optional port in --master"
    );
    let suffix = authority
        .as_str()
        .strip_prefix(host)
        .context("invalid Master host")?;
    if !suffix.is_empty() {
        ensure!(
            suffix
                .strip_prefix(':')
                .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
                && uri.port_u16().is_some_and(|n| n != 0),
            "invalid Master port"
        );
    }
    match uri.scheme_str() {
        Some("https") => Ok(uri),
        Some("http") => {
            // Don't rely on DNS to keep a plaintext credential local.
            let ip = if host.eq_ignore_ascii_case("localhost") {
                IpAddr::V4(Ipv4Addr::LOCALHOST)
            } else if let Some(v6) = host.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
                IpAddr::V6(v6.parse().context("invalid Master IPv6 address")?)
            } else {
                IpAddr::V4(host.parse().context("use HTTPS for a remote Master")?)
            };
            ensure!(ip.is_loopback(), "use HTTPS for a remote Master");
            let address = SocketAddr::new(ip, uri.port_u16().unwrap_or(80));
            Ok(format!("http://{address}").parse()?)
        }
        _ => bail!("use HTTPS for a remote Master or HTTP on loopback"),
    }
}

#[derive(Args)]
pub struct Project {
    /// Override the saved project for this command.
    #[arg(long)]
    project: Option<String>,
    /// Reuse this ID only to replay the same request.
    #[arg(long)]
    pub request_id: Option<String>,
    /// Print a machine-readable JSON response.
    #[arg(long)]
    pub json: bool,
    #[command(flatten)]
    connection: login::Options,
}

impl Project {
    pub fn open(self) -> Result<Session> {
        let request_id = self
            .request_id
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        ensure!(
            !request_id.trim().is_empty(),
            "request ID must not be blank"
        );
        let (client, project) = self.connection.open(self.project)?;
        Ok(Session {
            client,
            project,
            request_id,
            json: self.json,
        })
    }
}

pub struct Session {
    pub(super) client: Client,
    pub project: String,
    pub request_id: String,
    pub(super) json: bool,
}

impl Session {
    pub(super) fn wants_json(&self) -> bool {
        self.json
    }

    pub(super) async fn request<
        I: Clone + prost::Message,
        O,
        F: Future<Output = Result<Response<O>, Status>>,
    >(
        &self,
        body: &I,
        method: impl FnMut(GrpcClient, Request<I>) -> F,
    ) -> Result<O> {
        ensure!(
            body.encoded_len() <= service::MAX_REQUEST_BYTES,
            "request exceeds the {} byte gRPC limit",
            service::MAX_REQUEST_BYTES
        );
        Ok(self
            .client
            .unary(body, method)
            .await
            .map_err(diagnostic)?
            .body)
    }

    /// Include the replay key even if writing a committed reply fails.
    pub async fn invoke<
        I: Clone + prost::Message,
        O,
        F: Future<Output = Result<Response<O>, Status>>,
    >(
        &self,
        body: &I,
        method: impl FnMut(GrpcClient, Request<I>) -> F,
        render: impl FnOnce(&mut dyn Write, O, bool) -> Result<()>,
    ) -> Result<()> {
        let result = async {
            let reply = self.request(body, method).await?;
            let mut out = io::stdout().lock();
            render(&mut out, reply, self.json)?;
            out.flush()?;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        result.with_context(|| RequestContext {
            request_id: self.request_id.clone(),
        })
    }

    pub async fn invoke_with_timeout<
        I: Clone + prost::Message,
        O,
        F: Future<Output = Result<Response<O>, Status>>,
    >(
        &self,
        body: &I,
        timeout: Duration,
        method: impl FnOnce(GrpcClient, Request<I>) -> F,
        render: impl FnOnce(&mut dyn Write, O, bool) -> Result<()>,
    ) -> Result<()> {
        let result = async {
            ensure!(
                body.encoded_len() <= service::MAX_REQUEST_BYTES,
                "request exceeds the {} byte gRPC limit",
                service::MAX_REQUEST_BYTES
            );
            let reply = self
                .client
                .unary_with_timeout(body, timeout, method)
                .await
                .map_err(diagnostic)?
                .body;
            let mut out = io::stdout().lock();
            render(&mut out, reply, self.json)?;
            out.flush()?;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        result.with_context(|| RequestContext {
            request_id: self.request_id.clone(),
        })
    }
}

// Preserve punctuation and non-ASCII text without letting a remote line
// break or terminal control sequence alter other fields.
pub fn text(value: &str) -> Cow<'_, str> {
    let control =
        |c: char| c.is_control() || matches!(c, '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}');
    if !value.chars().any(control) {
        return Cow::Borrowed(value);
    }
    let mut line = String::with_capacity(value.len());
    for c in value.chars() {
        if control(c) {
            line.extend(c.escape_debug());
        } else {
            line.push(c);
        }
    }
    Cow::Owned(line)
}

#[derive(Debug)]
struct RpcDiagnostic {
    code: String,
    retryable: bool,
    replay_same_request_id: bool,
    display: String,
}

impl std::fmt::Display for RpcDiagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.display)
    }
}

impl std::error::Error for RpcDiagnostic {}

#[derive(Debug)]
struct RequestContext {
    request_id: String,
}

impl std::fmt::Display for RequestContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "request {:?}", self.request_id)
    }
}

impl std::error::Error for RequestContext {}

fn is_optimistic_conflict(code: &str) -> bool {
    matches!(
        code,
        "STALE_GRAPH" | "STALE_NODE" | "STALE_FAILURE" | "STALE_ARTIFACT"
    )
}

pub fn format_json_error(error: &anyhow::Error) -> serde_json::Value {
    let mut code = None;
    let mut retryable = false;
    let mut replay_same_request_id = false;
    let mut request_id = error
        .downcast_ref::<RequestContext>()
        .map(|ctx| ctx.request_id.clone());

    for cause in error.chain() {
        if request_id.is_none()
            && let Some(ctx) = cause.downcast_ref::<RequestContext>()
        {
            request_id = Some(ctx.request_id.clone());
        }
        if code.is_none()
            && let Some(diag) = cause.downcast_ref::<RpcDiagnostic>()
        {
            code = Some(diag.code.clone());
            retryable = diag.retryable;
            replay_same_request_id = diag.replay_same_request_id;
        }
    }

    let message = format!("{error:#}");
    let code = code.unwrap_or_else(|| {
        let stripped = message
            .split_once(": ")
            .map_or(message.as_str(), |(_, rest)| rest);
        if let Some(token) = stripped.split_whitespace().next()
            && token.len() >= 3
            && token
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
            && token.bytes().next().is_some_and(|b| b.is_ascii_uppercase())
        {
            if is_optimistic_conflict(token) {
                retryable = true;
            }
            return token.to_owned();
        }
        "CLI_ERROR".to_owned()
    });

    let mut obj = serde_json::Map::new();
    obj.insert("code".into(), serde_json::Value::String(code));
    obj.insert("retryable".into(), serde_json::Value::Bool(retryable));
    obj.insert(
        "replay_same_request_id".into(),
        serde_json::Value::Bool(replay_same_request_id),
    );
    if let Some(req_id) = request_id {
        obj.insert("request_id".into(), serde_json::Value::String(req_id));
    }
    obj.insert("message".into(), serde_json::Value::String(message));
    serde_json::json!({ "error": obj })
}

pub(super) fn diagnostic(status: Status) -> anyhow::Error {
    if let Some(detail) = service::rejection(&status) {
        let conflict = is_optimistic_conflict(&detail.code);
        let display = format!("{}  {}", text(&detail.code), text(status.message()));
        return anyhow::Error::new(RpcDiagnostic {
            code: detail.code,
            retryable: conflict,
            replay_same_request_id: false,
            display,
        });
    }
    let code = format!("{:?}", status.code());
    let transport_retryable = service::retryable(&status);
    let mut display = format!("{code}  {}", text(status.message()));
    // Tonic often reports only "transport error" in the message. Keep
    // the underlying TLS or I/O diagnostic, without dumping metadata.
    let mut cause = status.source();
    while let Some(error) = cause {
        let message = error.to_string();
        let message = text(&message);
        if !display.ends_with(message.as_ref()) {
            display.push_str("  ");
            display.push_str(&message);
        }
        cause = error.source();
    }
    anyhow::Error::new(RpcDiagnostic {
        code,
        retryable: transport_retryable,
        replay_same_request_id: transport_retryable,
        display,
    })
}

/// JSON retains the exact signed Unix millisecond count. Terminal users
/// get UTC dates when the timestamp falls within the RFC 3339 range.
pub fn utc(ms: i64) -> String {
    use time::{OffsetDateTime, format_description::well_known::Rfc3339};

    OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
        .ok()
        .and_then(|date| date.format(&Rfc3339).ok())
        .unwrap_or_else(|| format!("{ms} ms UTC"))
}

pub fn json(out: &mut dyn Write, value: impl serde::Serialize) -> Result<()> {
    serde_json::to_writer(&mut *out, &value)?;
    writeln!(out)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_preserve_milliseconds_and_out_of_range_dates() {
        assert_eq!(utc(1), "1970-01-01T00:00:00.001Z");
        assert_eq!(utc(-1), "1969-12-31T23:59:59.999Z");
        assert_eq!(utc(i64::MAX), format!("{} ms UTC", i64::MAX));
    }

    #[test]
    fn terminal_output_preserves_quotes_and_escapes_controls() {
        let label = r#"C:\survey\'approved' "第 2 页""#;
        assert_eq!(text(label), label);
        assert_eq!(
            text(&format!("{label}\n\x1b[32m")),
            format!("{label}\\n\\u{{1b}}[32m")
        );
    }

    #[test]
    fn credentials_need_a_trusted_transport_and_a_bare_origin() {
        for url in [
            "http://127.0.0.1:7331",
            "http://[::1]:8080/",
            "https://example.org",
        ] {
            address(url).unwrap();
        }
        assert_eq!(
            address("http://localhost:8080").unwrap().host(),
            Some("127.0.0.1")
        );
        for url in [
            "http://example.org",
            "http://127.0.0.1.example.org",
            "http://192.0.2.1",
            "http://[::]",
            "http://[::1]typo:7331",
            "http://[::1]:",
            "http://[::1]:0",
            "https://[::1]extra:443",
            "ftp://localhost",
            "https://user@example.org",
            "https://example.org/app",
            "https://example.org?p=1",
            "https://example.org#frag",
            "https://localhost:99999",
            "https://localhost:ab",
        ] {
            assert!(address(url).is_err(), "{url}");
        }
    }
}
