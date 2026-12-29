//! Synchronous Master state, owned by a single writer. Only the authenticated
//! service constructs calls. The writer rechecks permissions even on replay.

use std::collections::HashMap;
use std::path::Path;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::schedule::{Dependency, Schedule, ScheduleError, Status, Task};

mod tasks;
pub use tasks::{Access, Grant, NewTask, TaskCreated};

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
    fn authorize(&self, required: Role) -> Result<()> {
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
    #[error("expected one UTF-8 JSON payload")]
    InvalidPayload,
    #[error("missing prerequisite {0}")]
    MissingPrerequisite(String),
    #[error("duplicate prerequisite {0}")]
    DuplicatePrerequisite(String),
    #[error("invalid artifact scope")]
    InvalidScope,
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("permission denied")]
    Forbidden,
    #[error("missing project, caller or request ID")]
    InvalidIdentity,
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
}

impl Store {
    /// Own the database exclusively for the lifetime of its in-memory indexes.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db = Connection::open(path)?;
        db.execute_batch(include_str!("schema.sql"))?;
        let mut schedules = HashMap::new();
        let mut query = db.prepare("SELECT project_id FROM projects")?;
        for project in query.query_map([], |row| row.get::<_, String>(0))? {
            let project = project?;
            schedules.insert(project.clone(), load_schedule(&db, &project)?);
        }
        drop(query);
        Ok(Self { db, schedules })
    }

    pub fn schedule(&self, project: &str) -> Option<&Schedule> {
        self.schedules.get(project)
    }

    /// A deterministic rejection rolls back the operation but keeps its
    /// receipt. System errors roll back both, so the same request can retry.
    fn write<R: Serialize + DeserializeOwned, Publish: FnOnce(&mut Schedule)>(
        &mut self,
        call: Call<'_>,
        required: Role,
        method: &str,
        input: &impl Serialize,
        apply: impl FnOnce(&Connection, Option<&Schedule>) -> Result<(R, Publish)>,
    ) -> Result<R> {
        call.authorize(required)?;
        let fingerprint = Sha256::digest(serde_json::to_vec(input)?);
        let mut tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let key = [call.project, call.caller, method, call.request_id];
        let receipt = tx
            .query_row(
                "SELECT fingerprint, result FROM receipts
             WHERE project_id=?1 AND caller_id=?2 AND method=?3 AND request_id=?4",
                key,
                |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?)),
            )
            .optional()?;
        if let Some((stored, result)) = receipt {
            if stored != fingerprint.as_slice() {
                return Err(Rejection::RequestConflict.into());
            }
            return serde_json::from_slice::<std::result::Result<R, Rejection>>(&result)?
                .map_err(Error::from);
        }

        let mut sp = tx.savepoint()?;
        let (outcome, publish) = match apply(&sp, self.schedules.get(call.project)) {
            Ok((reply, next)) => (Ok(reply), Some(next)),
            Err(Error::Rejected(reason)) => {
                sp.rollback()?;
                (Err(reason), None)
            }
            Err(error) => return Err(error),
        };
        sp.commit()?;
        tx.execute(
            "INSERT INTO receipts(project_id, caller_id, method, request_id, fingerprint, result)
             VALUES (?1,?2,?3,?4,?5,?6)",
            params![
                call.project,
                call.caller,
                method,
                call.request_id,
                fingerprint.as_slice(),
                serde_json::to_vec(&outcome)?
            ],
        )?;
        tx.commit()?;
        if let Some(publish) = publish {
            publish(self.schedules.entry(call.project.to_owned()).or_default());
        }
        outcome.map_err(Error::from)
    }
}

fn load_schedule(db: &Connection, project: &str) -> Result<Schedule> {
    let mut tasks =
        db.prepare("SELECT task_id, creation_order, status FROM tasks WHERE project_id=?1")?;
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
        db.prepare("SELECT task_id, depends_on FROM dependencies WHERE project_id=?1")?;
    let links = edges
        .query_map([project], |r| {
            Ok(Dependency {
                task_id: r.get(0)?,
                depends_on: r.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(Schedule::rebuild(rows, links)?)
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
