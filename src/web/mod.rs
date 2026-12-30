//! Same-origin JSON requests use the same gateway, writer and request
//! receipts as gRPC. The page never supplies an identity or a role.
use std::{sync::Arc, time::Duration};

use axum::{
    Router,
    body::{Bytes, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware,
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use crate::{
    access::{AccessError, Authorized, Credential, Gateway},
    json::Object,
    service::{MAX_REQUEST_BYTES, ResponseLimit},
    store::{self, Role},
};

mod operation;
mod results;
mod wire;
use operation::Operation;
use wire::Error;

#[derive(Clone)]
struct Api {
    gateway: Gateway,
    limit: usize,
    slots: Arc<Semaphore>,
    stop: CancellationToken,
}

pub fn router(gateway: Gateway, limit: ResponseLimit) -> Router {
    router_with_shutdown(gateway, limit, CancellationToken::new())
}

/// Stop admitting calls, including ones on previously accepted sockets.
/// Already authorized operations can finish and return their receipts.
pub fn router_with_shutdown(
    gateway: Gateway,
    limit: ResponseLimit,
    stop: CancellationToken,
) -> Router {
    let page = (
        [(
            header::CONTENT_SECURITY_POLICY,
            "default-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
        )],
        Html(include_str!("../../web/index.html")),
    );
    let style = (
        [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
        include_str!("../../web/style.css"),
    );
    let favicon = (
        [(header::CONTENT_TYPE, "image/svg+xml; charset=utf-8")],
        include_str!("../../web/favicon.svg"),
    );
    let script = |body: &'static str| {
        get((
            [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
            body,
        ))
    };
    Router::new()
        .route("/", get(page))
        .route("/style.css", get(style))
        .route("/favicon.svg", get(favicon))
        .route("/app.mjs", script(include_str!("../../web/app.mjs")))
        .route("/graph.mjs", script(include_str!("../../web/graph.mjs")))
        .route(
            "/timeline.mjs",
            script(include_str!("../../web/timeline.mjs")),
        )
        .route(
            "/project.mjs",
            script(include_str!("../../web/project.mjs")),
        )
        .route("/api.mjs", script(include_str!("../../web/api.mjs")))
        .route("/api", post(dispatch))
        .layer(middleware::map_response(no_cache))
        .with_state(Api {
            gateway,
            stop,
            limit: limit.get() as usize,
            slots: Arc::new(Semaphore::new(8)),
        })
}

async fn no_cache(mut reply: Response) -> Response {
    let headers = reply.headers_mut();
    headers.insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    headers.insert(header::X_CONTENT_TYPE_OPTIONS, "nosniff".parse().unwrap());
    reply
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
    project_id: String,
    request_id: String,
    // A browser may pin the identity learned from its first status read.
    // Never use this value to choose an account or grant a permission.
    expected_caller_id: Option<String>,
    operation: Object<Operation>,
}

fn single<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, Error> {
    let mut values = headers.get_all(name).iter();
    let value = values
        .next()
        .map(|v| v.to_str())
        .transpose()
        .map_err(|_| Error::BAD_INPUT)?;
    if values.next().is_some() {
        return Err(Error::BAD_INPUT);
    }
    Ok(value)
}

fn same_origin(origin: &str, host: &str) -> bool {
    fn address(value: &str) -> Option<(String, u16)> {
        let parsed = value.parse::<axum::http::uri::Authority>().ok()?;
        if parsed.host().is_empty() || value.contains('@') {
            return None;
        }
        let port = if parsed.host().len() == value.len() {
            80
        } else {
            parsed.port_u16()?
        };
        Some((parsed.host().to_ascii_lowercase(), port))
    }
    let Some((scheme, authority)) = origin.split_once("://") else {
        return false;
    };
    scheme.eq_ignore_ascii_case("http")
        && matches!(
            (address(authority), address(host)),(Some(a),Some(b)) if a==b
        )
}

fn credential(request: &Request) -> Result<Credential, Error> {
    let headers = request.headers();
    // The local workspace is served over HTTP. Never infer a public
    // scheme from untrusted forwarding headers.
    if single(headers, "sec-fetch-site")?.is_some_and(|site| site != "same-origin") {
        return Err(Error::ORIGIN);
    }
    let host = single(headers, "host")?.ok_or(Error::ORIGIN)?;
    let origin = single(headers, "origin")?.ok_or(Error::ORIGIN)?;
    let name = host
        .parse::<axum::http::uri::Authority>()
        .map_err(|_| Error::ORIGIN)?;
    if !matches!(
        name.host().to_ascii_lowercase().as_str(),
        "127.0.0.1" | "localhost" | "[::1]"
    ) || !same_origin(origin, host)
    {
        return Err(Error::ORIGIN);
    }
    if headers.contains_key(header::AUTHORIZATION) {
        return Err(AccessError::Unauthenticated.into());
    }
    let credential = request
        .extensions()
        .get::<Credential>()
        .cloned()
        .ok_or(AccessError::Unauthenticated)?;
    if !single(headers, "content-type")?
        .and_then(|s| s.split(';').next())
        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/json"))
    {
        return Err(Error::MEDIA_TYPE);
    }
    Ok(credential)
}

async fn dispatch(State(api): State<Api>, request: Request) -> Result<Response, Error> {
    if api.stop.is_cancelled() {
        return Err(Error::UNAVAILABLE);
    }
    let identity = credential(&request)?;
    let caller = api.gateway.authenticate_web(&identity)?;
    let slot = api
        .slots
        .try_acquire_owned()
        .map_err(|_| Error::UNAVAILABLE)?;
    let read = timeout(
        Duration::from_secs(30),
        to_bytes(request.into_body(), MAX_REQUEST_BYTES),
    );
    let bytes = api
        .stop
        .run_until_cancelled(read)
        .await
        .ok_or(Error::UNAVAILABLE)?
        .map_err(|_| Error::TIMEOUT)?
        .map_err(|error| {
            if std::error::Error::source(&error)
                .is_some_and(|cause| cause.is::<http_body_util::LengthLimitError>())
            {
                Error::TOO_LARGE
            } else {
                Error::BAD_INPUT
            }
        })?;
    let (Object(call), slot) = tokio::task::spawn_blocking(move || {
        serde_json::from_slice::<Object<Call>>(&bytes).map(|call| (call, slot))
    })
    .await
    .map_err(|_| Error::UNAVAILABLE)?
    .map_err(|_| Error::BAD_INPUT)?;
    if api.stop.is_cancelled() {
        return Err(Error::UNAVAILABLE);
    }
    if call
        .expected_caller_id
        .as_deref()
        .is_some_and(|id| id != caller.as_ref())
    {
        // This credential no longer authenticates the signed-in caller.
        // End that session even if both accounts have identical grants.
        return Err(AccessError::Unauthenticated.into());
    }
    let operation = call.operation.0;
    // Recheck the identity after a slow upload, including when a new
    // account no longer has permission for this operation.
    let auth = match api.gateway.authorize(
        &identity,
        &call.project_id,
        &call.request_id,
        operation.role(),
    ) {
        Ok(auth) if auth.caller() == caller.as_ref() => auth,
        Ok(_) => return Err(AccessError::Unauthenticated.into()),
        Err(AccessError::Forbidden)
            if api
                .gateway
                .authenticate_web(&identity)
                .is_ok_and(|id| id != caller) =>
        {
            return Err(AccessError::Unauthenticated.into());
        }
        Err(error) => return Err(error.into()),
    };
    // Status establishes the workspace identity. A committed write must
    // always fit in the minimum response limit, even for a long caller ID.
    let include_caller = matches!(operation, Operation::GetProjectStatus { .. });
    operation
        .run(Session {
            auth,
            slot,
            limit: api.limit,
            include_caller,
        })
        .await
}

#[derive(Serialize)]
struct Reply<'a, T> {
    #[serde(skip_serializing_if = "Option::is_none")]
    caller_id: Option<&'a str>,
    role: &'a str,
    result: T,
}

// Move the permit with the memory it bounds, including blocking work and
// queued transactions that outlive a cancelled HTTP request.
struct Session {
    auth: Authorized,
    slot: OwnedSemaphorePermit,
    limit: usize,
    include_caller: bool,
}

struct ResponseData {
    _slot: OwnedSemaphorePermit,
    bytes: Vec<u8>,
}

impl AsRef<[u8]> for ResponseData {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Session {
    async fn execute<T: Serialize + Send + 'static>(
        self,
        operation: impl FnOnce(&mut store::Store, store::Call<'_>) -> store::Result<T> + Send + 'static,
    ) -> Result<Response, Error> {
        let Self {
            auth,
            slot,
            limit,
            include_caller,
        } = self;
        // A refused deletion can contain a large list of successors. Bind
        // the same permit to these receipts as to successful results.
        let (result, slot) = auth
            .execute(move |s, c| match operation(s, c) {
                Ok(result) => Ok((Ok(result), slot)),
                Err(store::Error::Rejected(reason)) => {
                    Ok((Err(wire::Blocked::try_from(reason)?), slot))
                }
                Err(other) => Err(other),
            })
            .await?;
        let user = auth.clone();
        let output = tokio::task::spawn_blocking(move || {
            let role = match user.role() {
                Role::Member => "member",
                Role::Admin => "admin",
                Role::Slave => return Err(Error::FORBIDDEN),
            };
            let (status, bytes) = match result {
                Ok(result) => (
                    StatusCode::OK,
                    wire::encode(
                        &Reply {
                            caller_id: include_caller.then(|| user.caller()),
                            role,
                            result,
                        },
                        limit,
                    )?,
                ),
                Err(blocked) => (StatusCode::CONFLICT, wire::encode(&blocked, limit)?),
            };
            Ok((
                status,
                Bytes::from_owner(ResponseData { bytes, _slot: slot }),
            ))
        })
        .await
        .map_err(|_| Error::UNAVAILABLE)?;
        // A large history can take time to serialize. Never leak admin
        // fields if the caller has been demoted during encoding.
        auth.check()?;
        let (status, bytes) = output?;
        Ok((status, [(header::CONTENT_TYPE, "application/json")], bytes).into_response())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{access::Authority, writer::Writer};
    use serde::Serializer;
    use std::sync::mpsc;
    use tokio::sync::oneshot;

    struct Paused(oneshot::Sender<()>, mpsc::Receiver<()>);
    // A serializer is called through &self, but only once in each reply.
    struct Slow(std::sync::Mutex<Option<Paused>>);
    impl Serialize for Slow {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            let Paused(start, release) = self.0.lock().unwrap().take().unwrap();
            start.send(()).unwrap();
            release.recv_timeout(Duration::from_secs(5)).unwrap();
            s.serialize_str("restricted")
        }
    }

    #[tokio::test]
    async fn cancelled_encoding_holds_a_slot_and_revocation_withholds_a_completed_body() {
        let identity = Credential::from_key(crate::ssh::generate().unwrap().public_key());
        let config = serde_json::json!({"principals":[{"id":"owner","key_sha256":identity.sha256(),
            "grants":[{"project_id":"survey","role":"admin"}]}]});
        let authority = Authority::new(["survey".into()], config.to_string().as_bytes()).unwrap();
        let (writer, thread) = Writer::start(|| store::Store::open(":memory:"))
            .await
            .unwrap();
        let gateway = Gateway::new(writer, authority.clone());
        let slots = Arc::new(Semaphore::new(1));
        for cancel in [true, false] {
            let auth = gateway
                .authorize(&identity, "survey", "read", Role::Member)
                .unwrap();
            let session = Session {
                auth,
                slot: slots.clone().try_acquire_owned().unwrap(),
                limit: 4096,
                include_caller: true,
            };
            let (started, encoding) = oneshot::channel();
            let (release, blocked) = mpsc::channel();
            let task = tokio::spawn(session.execute(move |_, _| {
                Ok(Slow(std::sync::Mutex::new(Some(Paused(started, blocked)))))
            }));
            timeout(Duration::from_secs(5), encoding)
                .await
                .unwrap()
                .unwrap();
            if cancel {
                task.abort();
                assert!(task.await.unwrap_err().is_cancelled());
                assert_eq!(slots.available_permits(), 0);
                release.send(()).unwrap();
            } else {
                authority.replace(br#"{"principals":[]}"#).unwrap();
                release.send(()).unwrap();
                assert_eq!(
                    task.await.unwrap().unwrap_err().into_response().status(),
                    StatusCode::UNAUTHORIZED
                );
            }
            drop(
                timeout(Duration::from_secs(5), slots.acquire())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        thread.shutdown().await.unwrap();
    }
}
