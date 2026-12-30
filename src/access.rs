//! Both transports receive the verified SSH key from the connection, never the request.
//! Only the current project membership can supply a role to the writer.
use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

use russh::keys::{Algorithm, PublicKey};
use serde::Deserialize;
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
    #[error(
        "invalid access list, expected unique caller IDs, SSH key fingerprints and project roles"
    )]
    Invalid,
    #[error("access list refers to an unconfigured project")]
    Project,
    #[error("access registry unavailable")]
    Unavailable,
}

/// Fingerprint of the public key whose signature the SSH transport verified.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Credential(Arc<str>);

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Credential([redacted])")
    }
}

impl Credential {
    pub fn from_key(key: &PublicKey) -> Self {
        Self(crate::ssh::fingerprint(key).into())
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
    #[serde(default)]
    key_sha256: Option<String>,
    #[serde(default)]
    public_key: Option<String>,
    grants: Vec<Object<Membership>>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Membership {
    project_id: String,
    role: String,
}

#[derive(PartialEq, Eq)]
struct Principal {
    id: Arc<str>,
    roles: Option<HashMap<String, Role>>,
}
type Users = HashMap<Credential, Principal>;

/// Replace the whole access list atomically. Parsing never exposes a key
/// or file contents in errors. An empty principals list revokes all access.
#[derive(Clone)]
pub struct Authority {
    projects: Arc<HashSet<String>>,
    users: Arc<RwLock<Users>>,
    generation: Arc<AtomicU64>,
    changes: watch::Sender<()>,
}

impl Authority {
    /// Plain OpenSSH keys are trusted on every configured project. Comments
    /// are labels only; changing one must never rename a lease holder.
    pub fn from_keys(
        projects: impl IntoIterator<Item = String>,
        bytes: &[u8],
    ) -> Result<Self, ConfigError> {
        let authority = Self::empty(projects)?;
        authority.replace_keys(bytes)?;
        Ok(authority)
    }

    pub fn replace_keys(&self, bytes: &[u8]) -> Result<(), ConfigError> {
        let mut users = Users::new();
        for line in std::str::from_utf8(bytes)
            .map_err(|_| ConfigError::Invalid)?
            .lines()
            .map(str::trim)
        {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let key = PublicKey::from_openssh(line).map_err(|_| ConfigError::Invalid)?;
            if key.algorithm() != Algorithm::Ed25519 {
                return Err(ConfigError::Invalid);
            }
            let key = Credential::from_key(&key);
            let principal = Principal {
                id: key.sha256().into(),
                roles: None,
            };
            if users.insert(key, principal).is_some() {
                return Err(ConfigError::Invalid);
            }
        }
        self.publish(users)
    }

    pub(crate) fn contains(&self, key: &Credential) -> bool {
        self.users.read().is_ok_and(|users| users.contains_key(key))
    }

    pub(crate) fn changes(&self) -> watch::Receiver<()> {
        self.changes.subscribe()
    }

    /// List all configured projects accessible to `credential` along with their granted roles.
    pub fn projects_for(
        &self,
        credential: &Credential,
    ) -> Result<Vec<(String, Vec<&'static str>)>, AccessError> {
        let users = self.users.read().map_err(|_| AccessError::Forbidden)?;
        let principal = users.get(credential).ok_or(AccessError::Unauthenticated)?;
        let mut projects: Vec<(String, Vec<&'static str>)> = match &principal.roles {
            None => self
                .projects
                .iter()
                .map(|p| (p.clone(), vec!["admin", "member", "slave"]))
                .collect(),
            Some(map) => map
                .iter()
                .filter(|(p, _)| self.projects.contains(*p))
                .map(|(p, role)| {
                    let roles = match role {
                        Role::Admin => vec!["admin", "member"],
                        Role::Member => vec!["member"],
                        Role::Slave => vec!["slave"],
                    };
                    (p.clone(), roles)
                })
                .collect(),
        };
        projects.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(projects)
    }

    /// Embedded services can restrict the projects and roles of individual
    /// SSH fingerprints. The standalone Master uses plain authorized_keys.
    pub fn new(
        projects: impl IntoIterator<Item = String>,
        config: &[u8],
    ) -> Result<Self, ConfigError> {
        let authority = Self::empty(projects)?;
        authority.replace(config)?;
        Ok(authority)
    }

    fn empty(projects: impl IntoIterator<Item = String>) -> Result<Self, ConfigError> {
        let mut names = HashSet::new();
        for project in projects {
            if project.trim().is_empty() || !names.insert(project) {
                return Err(ConfigError::Invalid);
            }
        }
        Ok(Self {
            projects: Arc::new(names),
            users: Arc::default(),
            generation: Arc::new(AtomicU64::new(0)),
            changes: watch::Sender::default(),
        })
    }

    pub fn replace(&self, config: &[u8]) -> Result<(), ConfigError> {
        let Object(config): Object<Config> =
            serde_json::from_slice(config).map_err(|_| ConfigError::Invalid)?;
        let mut users = Users::new();
        let mut identities = HashSet::new();
        for Object(account) in config.principals {
            if account.id.trim().is_empty() || !identities.insert(account.id.clone()) {
                return Err(ConfigError::Invalid);
            }
            let key = match (account.key_sha256, account.public_key) {
                (Some(fp), None) => {
                    if !matches!(fp.parse(), Ok(russh::keys::ssh_key::Fingerprint::Sha256(_))) {
                        return Err(ConfigError::Invalid);
                    }
                    Credential(fp.into())
                }
                (None, Some(line)) => {
                    let parsed =
                        PublicKey::from_openssh(line.trim()).map_err(|_| ConfigError::Invalid)?;
                    if parsed.algorithm() != Algorithm::Ed25519 {
                        return Err(ConfigError::Invalid);
                    }
                    Credential::from_key(&parsed)
                }
                _ => return Err(ConfigError::Invalid),
            };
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
            if users
                .insert(
                    key,
                    Principal {
                        id: account.id.into(),
                        roles: Some(roles),
                    },
                )
                .is_some()
            {
                return Err(ConfigError::Invalid);
            }
        }
        self.publish(users)
    }

    fn publish(&self, users: Users) -> Result<(), ConfigError> {
        let mut guard = self.users.write().map_err(|_| ConfigError::Unavailable)?;
        if *guard == users {
            return Ok(());
        }
        let previous = std::mem::replace(&mut *guard, users);
        self.generation.fetch_add(1, Ordering::Release);
        drop(guard);
        drop(previous);
        self.changes.send_replace(());
        Ok(())
    }

    fn resolve(
        &self,
        credential: &Credential,
        project: &str,
        operation: Role,
    ) -> Result<(Arc<str>, Role, u64), AccessError> {
        let users = self.users.read().map_err(|_| AccessError::Forbidden)?;
        let principal = users.get(credential).ok_or(AccessError::Unauthenticated)?;
        if project.trim().is_empty() {
            return Err(AccessError::InvalidIdentity);
        }
        let role = match &principal.roles {
            Some(roles) => *roles.get(project).ok_or(AccessError::Forbidden)?,
            None if !self.projects.contains(project) => return Err(AccessError::Forbidden),
            None if operation == Role::Slave => Role::Slave,
            None => Role::Admin,
        };
        let generation = self.generation.load(Ordering::Acquire);
        Ok((principal.id.clone(), role, generation))
    }
}

#[derive(Clone)]
pub struct Gateway {
    writer: Writer,
    pub(crate) authority: Authority,
}

impl Gateway {
    pub fn new(writer: Writer, authority: Authority) -> Self {
        Self { writer, authority }
    }

    /// Reject unregistered SSH keys before reading a potentially large HTTP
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
            .as_ref()
            .is_none_or(|roles| {
                roles
                    .values()
                    .any(|role| matches!(role, Role::Member | Role::Admin))
            })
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
        let (caller, role, verified_gen) = self.authority.resolve(credential, project, required)?;
        let request = Authorized {
            gateway: self.clone(),
            credential: credential.clone(),
            base_caller: caller.clone(),
            caller,
            role,
            project: project.into(),
            request_id: request_id.into(),
            verified_gen,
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
    base_caller: Arc<str>,
    caller: Arc<str>,
    role: Role,
    project: Arc<str>,
    request_id: Arc<str>,
    verified_gen: u64,
}

impl Authorized {
    /// Partition a verified Slave principal into an explicit concurrent worker
    /// slot (1..=64) while retaining base-key authorization and revocation checks.
    pub(crate) fn with_slave_slot(mut self, slot: u8) -> Self {
        debug_assert_eq!(self.role, Role::Slave);
        self.caller = format!("{}#{slot}", self.base_caller).into();
        self
    }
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
        if self.gateway.authority.generation.load(Ordering::Acquire) == self.verified_gen {
            return Ok(());
        }
        let (caller, role, _) =
            self.gateway
                .authority
                .resolve(&self.credential, &self.project, self.role)?;
        // Promotion preserves all member rights. The admitted request
        // retains its original, narrower role when calling the store.
        let promoted = self.role == Role::Member && role == Role::Admin;
        if caller != self.base_caller || (role != self.role && !promoted) {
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
