//! Shared request boundary for gRPC and HTTP. Credentials identify callers.
//! Only the current project membership can supply a role to the writer.
use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::{Arc, RwLock},
};

use serde::Deserialize;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::watch;
use tracing::Instrument;

use crate::{
    json::Object,
    store::{self, Call, Role, Store},
    writer::{Writer, WriterError},
};

#[derive(Debug, Error)]
pub enum AccessError {
    #[error("authentication required")]
    Unauthenticated,
    #[error("permission denied")]
    Forbidden,
    #[error("missing project or request ID")]
    InvalidIdentity,
    #[error(transparent)]
    Rejected(store::Rejection),
    #[error("project operation failed")]
    Backend(#[source] WriterError),
}

impl From<WriterError> for AccessError {
    fn from(error: WriterError) -> Self {
        match error {
            WriterError::Store(store::Error::Forbidden) => Self::Forbidden,
            WriterError::Store(store::Error::InvalidIdentity) => Self::InvalidIdentity,
            WriterError::Store(store::Error::Rejected(reason)) => Self::Rejected(reason),
            error => Self::Backend(error),
        }
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("invalid access list, expected unique caller IDs, token digests and project roles")]
    Invalid,
    #[error("access list refers to an unconfigured project")]
    Project,
    #[error("access registry unavailable")]
    Unavailable,
}

/// Only keep a digest of the opaque bearer credential. Tokens must be
/// randomly generated secrets. Never use a password as a token.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Credential(String);

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Credential([redacted])")
    }
}

impl Credential {
    pub fn from_token(token: &str) -> Result<Self, AccessError> {
        let body = token.trim_end_matches('=');
        if body.is_empty()
            || !body
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._~+/".contains(&b))
        {
            return Err(AccessError::Unauthenticated);
        }
        Ok(Self(crate::hex(&Sha256::digest(token.as_bytes()))))
    }

    /// Exactly one Authorization field. Reject ambiguous or combined values.
    pub fn from_headers<'a>(
        values: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<Self, AccessError> {
        let mut values = values.into_iter();
        let (scheme, token) = values
            .next()
            .and_then(|b| std::str::from_utf8(b).ok())
            .and_then(|s| s.split_once(' '))
            .ok_or(AccessError::Unauthenticated)?;
        if !scheme.eq_ignore_ascii_case("Bearer") || values.next().is_some() {
            return Err(AccessError::Unauthenticated);
        }
        Self::from_token(token.trim_start_matches(' '))
    }

    pub fn sha256(&self) -> &str {
        &self.0
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    principals: Vec<Object<Account>>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Account {
    id: String,
    token_sha256: String,
    grants: Vec<Object<Membership>>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Membership {
    project_id: String,
    role: String,
}

struct Principal {
    id: Arc<str>,
    roles: HashMap<String, Role>,
}
type Users = HashMap<Credential, Principal>;

/// Replace the whole access list atomically. Parsing never exposes a token
/// or file contents in errors. An empty principals list revokes all access.
#[derive(Clone)]
pub struct Authority {
    projects: Arc<HashSet<String>>,
    users: Arc<RwLock<Users>>,
    changes: watch::Sender<()>,
}

impl Authority {
    pub fn new(
        projects: impl IntoIterator<Item = String>,
        config: &[u8],
    ) -> Result<Self, ConfigError> {
        let mut names = HashSet::new();
        for project in projects {
            if project.trim().is_empty() || !names.insert(project) {
                return Err(ConfigError::Invalid);
            }
        }
        let authority = Self {
            projects: Arc::new(names),
            users: Arc::default(),
            changes: watch::Sender::default(),
        };
        authority.replace(config)?;
        Ok(authority)
    }

    pub fn replace(&self, config: &[u8]) -> Result<(), ConfigError> {
        let Object(config): Object<Config> =
            serde_json::from_slice(config).map_err(|_| ConfigError::Invalid)?;
        let mut users = Users::new();
        let mut identities = HashSet::new();
        for Object(account) in config.principals {
            if account.id.trim().is_empty()
                || !identities.insert(account.id.clone())
                || account.token_sha256.len() != 64
                || !account.token_sha256.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(ConfigError::Invalid);
            }
            let mut roles = HashMap::new();
            for Object(membership) in account.grants {
                if !self.projects.contains(&membership.project_id) {
                    return Err(ConfigError::Project);
                }
                let role = match membership.role.as_str() {
                    "admin" => Role::Admin,
                    "member" => Role::Member,
                    "slave" => Role::Slave,
                    _ => return Err(ConfigError::Invalid),
                };
                if roles.insert(membership.project_id, role).is_some() {
                    return Err(ConfigError::Invalid);
                }
            }
            let key = Credential(account.token_sha256.to_ascii_lowercase());
            if users
                .insert(
                    key,
                    Principal {
                        id: account.id.into(),
                        roles,
                    },
                )
                .is_some()
            {
                return Err(ConfigError::Invalid);
            }
        }
        let previous = std::mem::replace(
            &mut *self.users.write().map_err(|_| ConfigError::Unavailable)?,
            users,
        );
        drop(previous);
        self.changes.send_replace(());
        Ok(())
    }

    fn resolve(
        &self,
        credential: &Credential,
        project: &str,
    ) -> Result<(Arc<str>, Role), AccessError> {
        let users = self.users.read().map_err(|_| AccessError::Forbidden)?;
        let principal = users.get(credential).ok_or(AccessError::Unauthenticated)?;
        if project.trim().is_empty() {
            return Err(AccessError::InvalidIdentity);
        }
        let role = principal
            .roles
            .get(project)
            .copied()
            .ok_or(AccessError::Forbidden)?;
        Ok((principal.id.clone(), role))
    }
}

#[derive(Clone)]
pub struct Gateway {
    writer: Writer,
    authority: Authority,
}

impl Gateway {
    pub fn new(writer: Writer, authority: Authority) -> Self {
        Self { writer, authority }
    }

    /// Reject unknown bearer tokens before reading a potentially large HTTP
    /// request. The operation still needs a fresh project authorization.
    pub(crate) fn authenticate_web(
        &self,
        credential: &Credential,
    ) -> Result<Arc<str>, AccessError> {
        let users = self
            .authority
            .users
            .read()
            .map_err(|_| AccessError::Forbidden)?;
        let account = users.get(credential).ok_or(AccessError::Unauthenticated)?;
        account
            .roles
            .values()
            .any(|role| matches!(role, Role::Member | Role::Admin))
            .then(|| account.id.clone())
            .ok_or(AccessError::Forbidden)
    }

    pub fn authorize(
        &self,
        credential: &Credential,
        project: &str,
        request_id: &str,
        required: Role,
    ) -> Result<Authorized, AccessError> {
        let (caller, role) = self.authority.resolve(credential, project)?;
        let request = Authorized {
            gateway: self.clone(),
            credential: credential.clone(),
            caller,
            role,
            project: project.into(),
            request_id: request_id.into(),
        };
        request
            .call()
            .authorize(required)
            .map_err(WriterError::from)?;
        Ok(request)
    }
}

/// This binding cannot be reused under a new identity or an elevated role.
/// Revalidate at admission and before returning a result, including replays.
#[derive(Clone)]
pub struct Authorized {
    gateway: Gateway,
    credential: Credential,
    caller: Arc<str>,
    role: Role,
    project: Arc<str>,
    request_id: Arc<str>,
}

impl Authorized {
    pub(crate) fn access_changes(&self) -> watch::Receiver<()> {
        self.gateway.authority.changes.subscribe()
    }

    fn call(&self) -> Call<'_> {
        Call {
            caller: &self.caller,
            project: &self.project,
            role: self.role,
            request_id: &self.request_id,
        }
    }
    pub fn caller(&self) -> &str {
        &self.caller
    }
    pub fn project(&self) -> &str {
        &self.project
    }
    pub fn role(&self) -> Role {
        self.role
    }

    pub fn check(&self) -> Result<(), AccessError> {
        let (caller, role) = self
            .gateway
            .authority
            .resolve(&self.credential, &self.project)?;
        // Promotion preserves all member rights. The admitted request
        // retains its original, narrower role when calling the store.
        let promoted = self.role == Role::Member && role == Role::Admin;
        if caller != self.caller || (role != self.role && !promoted) {
            return Err(AccessError::Forbidden);
        }
        Ok(())
    }

    pub async fn execute<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Store, Call<'_>) -> store::Result<T> + Send + 'static,
    ) -> Result<T, AccessError> {
        self.check()?;
        let request = self.clone();
        let span = tracing::info_span!("request",project_id=%self.project,request_id=%self.request_id,caller_id=%self.caller);
        let result = self
            .gateway
            .writer
            .call(move |store| {
                request.check().map_err(|_| store::Error::Forbidden)?;
                operation(store, request.call())
            })
            .instrument(span)
            .await;
        // An already admitted transaction can commit during revocation.
        // Withhold the reply. A permitted retry can recover the receipt.
        self.check()?;
        Ok(result?)
    }
}
