//! Synchronous Master state, owned by a single writer. Only the authenticated
//! service constructs calls. The writer rechecks permissions even on replay.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use crate::artifact::Shared;
use crate::schedule::{Dependency, Schedule, ScheduleError, Status, Task};

mod activity;
mod artifacts;
mod attachments;
mod batch;
mod dashboard;
mod delivery;
mod export;
mod failures;
mod graph;
mod integration;
mod leases;
mod maintenance;
mod metrics;
mod rejection;
mod results;
mod split;
mod status;
mod tasks;
pub(crate) use activity::TimelineEntry;
pub use activity::{Attempt, ProjectActivity, SlaveActivity, TaskHistory};
pub use artifacts::{Artifact, ArtifactKind, ArtifactSummary, PinnedArtifact, ProjectArtifacts};
pub use attachments::{Attachment, Download, PreparedUpload, Upload, UploadHeader};
pub(crate) use attachments::{DownloadReader, valid_name as valid_attachment_name};
pub use batch::{BatchCreated, BatchTask, Rebuild};
pub(crate) use dashboard::{Dashboard, StatusWait, StatusWaitCheck};
pub use delivery::{
    CheckedDelivery, Delivered, DeliveryExtras, DeliveryPreflight, Outcome, RevisionCheck,
};
pub use export::TaskExport;
pub use failures::{FailedTask, Failure};
pub use graph::{ArtifactView, GraphView, TaskView};
pub use integration::ArtifactChange;
pub(crate) use leases::Idle;
pub use leases::{Assignment, Binding, Blocker, Claim, LeasePolicy, Progress, Renewal};
pub use maintenance::{
    Execution, MaintenanceInput, MaintenanceJob, MaintenanceProposal, MaintenanceResult, Operation,
};
pub use metrics::ProjectMetrics;
pub use results::{PublishedArtifact, TaskResult};
pub use status::{Decision, ProjectStatus, TaskDetails, TaskStatus};
pub use tasks::{
    Access, Grant, NewTask, ProposedTask, TaskCancelled, TaskCreated, TaskDeleted, TaskOptions,
    TaskRetried, TaskUpdate, TaskUpdated,
};
pub(crate) use tasks::{allows, valid_component, valid_path};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Member,
    Admin,
    Slave,
}

#[derive(Debug, Clone, Copy)]
pub struct Call<'a> {
    pub project: &'a str,
    pub caller: &'a str,
    pub role: Role,
    pub request_id: &'a str,
}

impl Call<'_> {
    pub(crate) fn authorize(&self, required: Role) -> Result<()> {
        if self.role != required && !(self.role == Role::Admin && required == Role::Member) {
            return Err(Error::Forbidden);
        }
        if [self.project, self.caller, self.request_id]
            .iter()
            .any(|id| id.trim().is_empty())
        {
            return Err(Error::InvalidIdentity);
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Error)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Rejection {
    #[error("request ID reused with different content")]
    RequestConflict,
    #[error("another instance of this Slave already holds a lease in this project")]
    InstanceConflict,
    #[error("expected one UTF-8 JSON payload")]
    InvalidPayload,
    #[error("expected a nonblank task name of at most 120 characters without control characters")]
    InvalidName,
    #[error("expected one UTF-8 JSON result")]
    InvalidOutputs,
    #[error("failure reason and any help request must be nonblank")]
    InvalidFailure,
    #[error("the failure has already changed")]
    StaleFailure,
    #[error("missing prerequisite {0}")]
    MissingPrerequisite(String),
    #[error("duplicate prerequisite {0}")]
    DuplicatePrerequisite(String),
    #[error("invalid artifact scope")]
    InvalidScope,
    #[error("invalid or conflicting initial artifact configuration")]
    InvalidArtifact,
    #[error("delivery does not match the snapshot assigned to this lease")]
    WrongSnapshot,
    #[error("invalid artifact revision or location")]
    InvalidRevision,
    #[error("only success may publish outputs, attachments or revisions")]
    InvalidDelivery,
    #[error("split mapping exceeds the response size limit")]
    SplitTooLarge,
    #[error("batch mapping exceeds the Master response size limit")]
    BatchTooLarge,
    #[error("empty or inconsistent task batch")]
    InvalidBatch,
    #[error("invalid attachment name, size or digest")]
    InvalidAttachment,
    #[error("unknown, unassigned or duplicate attachment")]
    UnavailableAttachment,
    #[error("attachment exceeds the configured size limit")]
    AttachmentTooLarge,
    #[error("the replacement must contain at least one task")]
    EmptySplit,
    #[error("invalid or duplicate local task ID: {0}")]
    InvalidLocalId(String),
    #[error("the proposed graph contains a cycle")]
    Cycle,
    #[error("task does not exist in the active graph")]
    MissingTask,
    #[error("task has no published result yet")]
    TaskNotDone,
    #[error("task version changed")]
    StaleNode,
    #[error("task version changed and the task has direct successors")]
    StaleDeletion {
        status: Status,
        successors: Vec<String>,
    },
    #[error("graph version changed")]
    StaleGraph,
    #[error("only a pending task can be edited")]
    NotPending,
    #[error("only a running task can be cancelled")]
    NotRunning,
    #[error("dependency does not exist")]
    MissingEdge,
    #[error("artifact revision changed")]
    StaleArtifact,
    #[error("task still has direct successors: {0:?}")]
    HasDependents(Vec<String>),
    #[error("cannot delete a {status:?} task with successors {successors:?}")]
    NotDeletable {
        status: Status,
        successors: Vec<String>,
    },
    #[error("lease is no longer current")]
    LeaseLost,
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("invalid lease duration, attempt limit or clock")]
    InvalidPolicy,
    #[error("a maintenance timer is already running for this project")]
    TimerActive,
    #[error("the project has not been configured")]
    UnknownProject,
    #[error("Master configuration omits existing project {0}")]
    MissingProject(String),
    #[error("permission denied")]
    Forbidden,
    #[error("missing project, caller or request ID")]
    InvalidIdentity,
    #[error("missing snapshot for an active lease")]
    MissingSnapshot,
    #[error("assignment exceeds the response size limit")]
    AssignmentTooLarge,
    #[error("increase the client response limit to receive the batch mapping")]
    BatchResponseTooLarge,
    #[error("provide the original file or Git configuration for {project}/{id} before recovery")]
    MissingSource { project: String, id: String },
    #[error("attachment storage is not available")]
    StorageUnavailable,
    #[error("shared artifact verification is unavailable")]
    SharedUnavailable,
    #[error("shared storage is required for {project}/{id}")]
    MissingShared { project: String, id: String },
    #[error("could not restore shared artifact {project}/{id}: {source}")]
    RecoverArtifact {
        project: String,
        id: String,
        source: crate::artifact::Error,
    },
    #[error(transparent)]
    Artifact(#[from] crate::artifact::Error),
    #[error("the attachment store is incomplete or inconsistent")]
    InconsistentStorage,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Rejected(#[from] Rejection),
    #[error(transparent)]
    Database(#[from] rusqlite::Error),
    #[error(transparent)]
    Schedule(#[from] ScheduleError),
    #[error(transparent)]
    Encoding(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

pub struct Store {
    db: Connection,
    schedules: HashMap<String, Schedule>,
    dispatch_changes: HashMap<String, leases::Waiters>,
    status_changes: HashMap<String, tokio::sync::watch::Sender<u64>>,
    maintenance_timers: HashMap<String, std::sync::Weak<()>>,
    maintenance_inputs: HashMap<String, std::sync::Arc<MaintenanceInput>>,
    clock: std::sync::Arc<dyn Fn() -> i64 + Send + Sync>,
    observed_at: i64,
    policy: LeasePolicy,
    storage: Option<std::sync::Arc<attachments::Storage>>,
    shared: Option<std::sync::Arc<Shared>>,
}

struct Startup<'a> {
    attachments: Option<(&'a Path, u64)>,
    shared: Option<Shared>,
    cancel: &'a CancellationToken,
}

fn utc_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

// Keep the exact JSON used by older receipts, including decimal byte
// arrays. Batch Serde's tiny writes without allocating the whole encoding.
fn fingerprint(input: &impl Serialize) -> Result<[u8; 32]> {
    use std::io::{self, BufWriter, Write};

    struct HashWriter(Sha256);
    impl Write for HashWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.update(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut writer = BufWriter::new(HashWriter(Sha256::new()));
    serde_json::to_writer(&mut writer, input)?;
    let hash = writer
        .into_inner()
        .map_err(io::IntoInnerError::into_error)?;
    Ok(hash.0.finalize().into())
}

impl Store {
    /// Own the database exclusively for the lifetime of its in-memory indexes.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_configured(path, LeasePolicy::default(), &BTreeMap::new())
    }

    /// Metadata-only mode for trusted integrations. Masters with mounted
    /// storage should use open_shared to check sources before registration.
    pub fn open_configured(
        path: impl AsRef<Path>,
        policy: LeasePolicy,
        projects: &BTreeMap<String, Vec<Artifact>>,
    ) -> Result<Self> {
        Self::open_inner(path, policy, projects, utc_millis, None)
    }

    /// Verify that every persisted project has its agents, and that a
    /// mount is available even for files awaiting their first publication.
    pub fn open_master(
        path: impl AsRef<Path>,
        policy: LeasePolicy,
        projects: &BTreeMap<String, Vec<Artifact>>,
        shared: Option<Shared>,
        attachments: (&Path, u64),
        cancel: &CancellationToken,
    ) -> Result<Self> {
        Self::open_inner(
            path,
            policy,
            projects,
            utc_millis,
            Some(Startup {
                attachments: Some(attachments),
                shared,
                cancel,
            }),
        )
    }

    /// Validate new sources before persisting their immutable identity.
    /// Recheck restored heads and active pins before returning a live Store.
    pub fn open_shared(
        path: impl AsRef<Path>,
        policy: LeasePolicy,
        projects: &BTreeMap<String, Vec<Artifact>>,
        shared: Shared,
        cancel: &CancellationToken,
    ) -> Result<Self> {
        Self::open_inner(
            path,
            policy,
            projects,
            utc_millis,
            Some(Startup {
                attachments: None,
                shared: Some(shared),
                cancel,
            }),
        )
    }

    /// The Master clock supplies UTC milliseconds. Slaves never supply time.
    pub fn open_with_clock(
        path: impl AsRef<Path>,
        policy: LeasePolicy,
        clock: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::open_inner(path, policy, &BTreeMap::new(), clock, None)
    }

    fn open_inner(
        path: impl AsRef<Path>,
        policy: LeasePolicy,
        projects: &BTreeMap<String, Vec<Artifact>>,
        clock: impl Fn() -> i64 + Send + Sync + 'static,
        startup: Option<Startup<'_>>,
    ) -> Result<Self> {
        let cancelled = || startup.as_ref().is_some_and(|s| s.cancel.is_cancelled());
        if cancelled() {
            return Err(crate::artifact::Error::Cancelled.into());
        }
        if policy.duration_ms <= 0 || policy.max_attempts == 0 {
            return Err(Error::InvalidPolicy);
        }
        let mut db = Connection::open(path)?;
        db.set_prepared_statement_cache_capacity(128);
        db.execute_batch(include_str!("schema.sql"))?;
        // SQLite is in exclusive locking mode. Validate restored heads,
        // active pins and new seeds together before registering anything.
        // All file reads stay outside the recovery transaction.
        let mut files = startup
            .as_ref()
            .and_then(|s| s.attachments)
            .map(|(root, limit)| attachments::Recovery::scan(&db, root, limit))
            .transpose()?;
        let mut verified_at = i64::MIN;
        let mut verified = std::collections::HashSet::new();
        if let Some(Startup {
            shared: Some(shared),
            cancel,
            ..
        }) = &startup
        {
            for (project, seeds) in projects {
                verified.extend(artifacts::verify_additions(
                    &db, shared, project, seeds, cancel,
                )?);
            }
            let last = db
                .query_row(
                    "SELECT observed_at FROM master_clock WHERE singleton=1",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .optional()?
                .unwrap_or(i64::MIN);
            verified_at = last.max(clock());
            verified.extend(artifacts::verify_required(
                &db,
                shared,
                cancel,
                verified_at,
            )?);
        }
        let tx = db.transaction()?;
        let legacy = tx.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))? == 0;
        for (project, seeds) in projects {
            artifacts::register(&tx, project, seeds, legacy)?;
        }
        if let Some(Startup { shared: None, .. }) = &startup
            && let Some((project, id)) = tx
                .query_row(
                    "SELECT project_id,artifact_id FROM artifacts LIMIT 1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?
        {
            return Err(Error::MissingShared { project, id });
        }
        // A backwards clock adjustment cannot resurrect an assignment
        // whose expired pins were intentionally skipped during validation.
        let observed_at = observe_time(&tx, clock().max(verified_at))?;
        // An interrupted review must wait for the next timer tick.
        tx.execute("DELETE FROM maintenance_runs WHERE result IS NULL", [])?;
        let persisted = tx
            .prepare("SELECT project_id FROM projects")?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut schedules = HashMap::new();
        let mut expired = Vec::new();
        for project in persisted {
            if files.is_some() && !projects.contains_key(&project) {
                return Err(Error::MissingProject(project));
            }
            expired.push((project.clone(), leases::expire(&tx, &project, observed_at)?));
            artifacts::recover(&tx, &project, legacy)?;
            schedules.insert(project.clone(), load_schedule(&tx, &project)?);
        }
        if legacy {
            if let Some(Startup {
                shared: Some(_),
                cancel,
                ..
            }) = &startup
            {
                artifacts::check_migration(&tx, &verified, cancel, observed_at)?;
            }
            tx.pragma_update(None, "user_version", 1)?;
        }
        if let Some(files) = &mut files {
            files.reconcile(&tx)?;
        }
        if cancelled() {
            return Err(crate::artifact::Error::Cancelled.into());
        }
        tx.execute_batch(include_str!("dashboard.sql"))?;
        tx.commit()?;
        for (project, updates) in expired {
            for update in updates {
                update.log_failure(&project);
            }
        }
        for project in schedules.keys() {
            delivery::try_cleanup_inputs(&db, project, None);
        }
        Ok(Self {
            db,
            storage: files.map(attachments::Recovery::finish),
            shared: startup.and_then(|s| s.shared).map(Into::into),
            schedules,
            dispatch_changes: HashMap::new(),
            status_changes: HashMap::new(),
            maintenance_timers: HashMap::new(),
            maintenance_inputs: HashMap::new(),
            policy,
            clock: std::sync::Arc::new(clock),
            observed_at,
        })
    }

    pub fn schedule(&self, project: &str) -> Option<&Schedule> {
        self.schedules.get(project)
    }

    pub(crate) fn clock(&self) -> std::sync::Arc<dyn Fn() -> i64 + Send + Sync> {
        self.clock.clone()
    }

    /// Read in the same writer operation as a successful claim or renewal.
    /// Replays observe time as well, even when they leave the deadline alone.
    pub(crate) fn observed_at(&self) -> i64 {
        self.observed_at
    }

    pub(crate) fn subscribe_status(&mut self, project: &str) -> tokio::sync::watch::Receiver<u64> {
        self.status_changes
            .entry(project.to_owned())
            .or_insert_with(|| tokio::sync::watch::channel(0).0)
            .subscribe()
    }

    pub(super) fn notify_status(&mut self, project: &str) {
        if let Some(tx) = self.status_changes.get(project) {
            let next = tx.borrow().wrapping_add(1);
            let _ = tx.send(next);
            if tx.receiver_count() == 0 {
                self.status_changes.remove(project);
            }
        }
    }

    /// A deterministic rejection rolls back the operation but keeps its
    /// receipt. System errors roll back both, so the same request can retry.
    fn write<R: Serialize + DeserializeOwned, Publish: FnOnce(&mut Schedule)>(
        &mut self,
        call: Call<'_>,
        required: Role,
        method: &str,
        input: &impl Serialize,
        apply: impl FnOnce(&Connection, Option<&Schedule>, i64) -> Result<(R, Publish)>,
    ) -> Result<R> {
        self.write_checked(call, required, method, input, |_| Ok(()), apply)
    }

    fn write_checked<R: Serialize + DeserializeOwned, Publish: FnOnce(&mut Schedule)>(
        &mut self,
        call: Call<'_>,
        required: Role,
        method: &str,
        input: &impl Serialize,
        check: impl FnOnce(&Connection) -> Result<()>,
        apply: impl FnOnce(&Connection, Option<&Schedule>, i64) -> Result<(R, Publish)>,
    ) -> Result<R> {
        call.authorize(required)?;
        let fingerprint = fingerprint(input)?;
        let mut tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        check(&tx)?;
        let key = [call.project, call.caller, method, call.request_id];
        let receipt = tx
            .prepare_cached(
                "SELECT fingerprint, result FROM receipts
             WHERE project_id=?1 AND caller_id=?2 AND method=?3 AND request_id=?4",
            )?
            .query_row(key, |row| {
                Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?))
            })
            .optional()?;
        if let Some((stored, result)) = receipt {
            if stored != fingerprint.as_slice() {
                return Err(Rejection::RequestConflict.into());
            }
            let replay = serde_json::from_slice::<std::result::Result<R, Rejection>>(&result)?;
            // Replays of assignments, renewals and transfers recheck the
            // live deadline even if no timer or fresh claim has run.
            if required == Role::Slave && replay.is_ok() {
                let now = observe_time(&tx, (self.clock)())?;
                tx.commit()?;
                self.observed_at = now;
            }
            return replay.map_err(Error::from);
        }

        let now = observe_time(&tx, (self.clock)())?;
        let mut sp = tx.savepoint()?;
        // A poll or failure list may expire leases, but often only writes
        // its receipt. Count changes between the clock and receipt writes.
        let before = sp.total_changes();
        let (outcome, publish) = match apply(&sp, self.schedules.get(call.project), now) {
            Ok((reply, next)) => (Ok(reply), Some(next)),
            Err(Error::Rejected(reason)) => {
                sp.rollback()?;
                (Err(reason), None)
            }
            Err(error @ Error::AssignmentTooLarge) => {
                // Roll back provisional work without saving a receipt. Retain
                // the observed time so a clock correction cannot revive an
                // expired lease after this retryable transport error.
                sp.rollback()?;
                sp.commit()?;
                tx.commit()?;
                self.observed_at = now;
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        let changed = sp.total_changes() != before;
        sp.commit()?;
        tx.prepare_cached(
            "INSERT INTO receipts(project_id, caller_id, method, request_id, fingerprint, result)
             VALUES (?1,?2,?3,?4,?5,?6)",
        )?
        .execute(params![
            call.project,
            call.caller,
            method,
            call.request_id,
            fingerprint.as_slice(),
            serde_json::to_vec(&outcome)?
        ])?;
        tx.commit()?;
        self.observed_at = now;
        if let Some(publish) = publish {
            publish(self.schedules.entry(call.project.to_owned()).or_default());
            if method == "ClaimTask"
                && let Some(waiters) = self.dispatch_changes.get(call.project)
            {
                waiters.notify_holder(call.caller);
            }
            // A renewal can only postpone an existing timer. Waiters
            // will recheck that deadline when the original timer fires.
            if changed
                && !matches!(
                    method,
                    "RenewLease" | "UploadAttachment" | "DownloadAttachment"
                )
            {
                self.maintenance_inputs.remove(call.project);
                self.notify_waiters(call.project);
                self.notify_status(call.project);
            }
        }
        if changed
            && !matches!(
                method,
                "AddTask" | "AddTasks" | "RenewLease" | "UploadAttachment" | "DownloadAttachment"
            )
        {
            self.try_cleanup_uploads(call.project);
        }
        outcome.map_err(Error::from)
    }
}

// A clock correction, even across a restart, cannot revive a lease after
// the Master has observed its deadline. Persist this outside the savepoint so
// a LEASE_LOST rejection records the observation along with its receipt.
fn observe_time(db: &Connection, now: i64) -> Result<i64> {
    Ok(db
        .prepare_cached(
            "INSERT INTO master_clock(singleton,observed_at) VALUES (1,?1)
         ON CONFLICT(singleton) DO UPDATE SET observed_at=max(observed_at,?1)
         RETURNING observed_at",
        )?
        .query_row([now], |r| r.get(0))?)
}

fn load_schedule(db: &Connection, project: &str) -> Result<Schedule> {
    let mut tasks = db.prepare_cached(
        "SELECT task_id, creation_order, status FROM tasks
         WHERE project_id=?1 AND status NOT IN ('DELETED','REPLACED')",
    )?;
    let rows = tasks
        .query_map([project], |r| {
            Ok(Task {
                id: r.get(0)?,
                creation_order: r.get(1)?,
                status: r.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut edges =
        db.prepare_cached("SELECT task_id, depends_on FROM current_edges WHERE project_id=?1")?;
    let links = edges
        .query_map([project], |r| {
            Ok(Dependency {
                task_id: r.get(0)?,
                depends_on: r.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut schedule = Schedule::rebuild(rows, links)?;
    let mut sched = db.prepare_cached(
        "SELECT s.task_id, s.priority, s.tags FROM task_scheduling s
         JOIN tasks t USING(project_id, task_id)
         WHERE s.project_id=?1 AND t.status NOT IN ('DELETED','REPLACED')",
    )?;
    let mut srows = sched.query([project])?;
    while let Some(r) = srows.next()? {
        let id: String = r.get(0)?;
        let priority: i64 = r.get(1)?;
        let tags: Vec<String> = serde_json::from_slice(&r.get::<_, Vec<u8>>(2)?)?;
        schedule.set_scheduling(&id, priority as i32, tags.into_iter().collect());
    }
    Ok(schedule)
}

impl rusqlite::types::FromSql for Status {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        match value.as_str()? {
            "PENDING" => Ok(Self::Pending),
            "RUNNING" => Ok(Self::Running),
            "DONE" => Ok(Self::Done),
            "FAILED" => Ok(Self::Failed),
            "REPLACED" => Ok(Self::Replaced),
            "DELETED" => Ok(Self::Deleted),
            _ => Err(rusqlite::types::FromSqlError::InvalidType),
        }
    }
}
