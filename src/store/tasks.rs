use std::collections::HashSet;

use super::*;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase", try_from = "String")]
pub enum Access {
    Read,
    Write,
}

impl TryFrom<String> for Access {
    type Error = &'static str;

    fn try_from(value: String) -> std::result::Result<Self, Self::Error> {
        match value.as_str() {
            "read" => Ok(Self::Read),
            "write" => Ok(Self::Write),
            _ => Err("expected read or write"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub id: String,
    pub access: Access,
    #[serde(default)]
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewTask {
    pub depends_on: Vec<String>,
    /// The original Protobuf bytes. Empty means absent, b"null" is a value.
    pub payload: Vec<u8>,
    #[serde(default)]
    pub scope: Vec<Grant>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProposedTask {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(flatten)]
    pub task: NewTask,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskCreated {
    pub task_id: String,
    pub status: Status,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskDeleted {
    pub task_id: String,
    pub status: Status,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskCancelled {
    pub task_id: String,
    pub status: Status,
    pub node_version: u64,
}

pub(super) fn bump_graph(db: &Connection, project: &str) -> Result<()> {
    db.prepare_cached(
        "INSERT INTO projects(project_id, graph_version) VALUES (?1,1)
         ON CONFLICT(project_id) DO UPDATE SET graph_version=graph_version+1",
    )?
    .execute([project])?;
    Ok(())
}

pub(crate) fn valid_path(path: &str) -> bool {
    path.split('/').all(valid_component)
}

pub(crate) fn valid_component(name: &str) -> bool {
    !(matches!(name, "" | "." | "..")
        || name.eq_ignore_ascii_case(".git")
        || name.contains(['/', '\\', '\0'])
        || cfg!(windows) && name.contains(':'))
}

pub(super) fn check_scope(db: &Connection, project: &str, grants: &[Grant]) -> Result<()> {
    let mut kinds = HashMap::new();
    for grant in grants {
        if grant.id.trim().is_empty() || grant.paths.iter().any(|path| !valid_path(path)) {
            return Err(Rejection::InvalidScope.into());
        }
        if !kinds.contains_key(&grant.id) {
            let kind = db
                .prepare_cached(
                    "SELECT kind FROM current_artifacts WHERE project_id=?1 AND artifact_id=?2",
                )?
                .query_row([project, &grant.id], |r| r.get::<_, ArtifactKind>(0))
                .optional()?
                .ok_or(Rejection::InvalidScope)?;
            kinds.insert(&grant.id, kind);
        }
        if kinds[&grant.id] == ArtifactKind::File && !grant.paths.is_empty() {
            return Err(Rejection::InvalidScope.into());
        }
    }
    Ok(())
}

pub(super) fn validate(db: &Connection, project: &str, task: &NewTask) -> Result<()> {
    if !crate::json::valid(&task.payload) {
        return Err(Rejection::InvalidPayload.into());
    }
    check_scope(db, project, &task.scope)?;
    let mut seen = HashSet::new();
    for id in &task.depends_on {
        if !seen.insert(id) {
            return Err(Rejection::DuplicatePrerequisite(id.clone()).into());
        }
    }
    Ok(())
}

pub(super) fn insert_node(db: &Connection, project: &str, task: &NewTask) -> Result<(String, u64)> {
    let id = uuid::Uuid::new_v4().to_string();
    let order = db
        .prepare_cached(
            "INSERT INTO tasks(project_id, task_id, payload, scope, status)
         VALUES (?1,?2,?3,?4,'PENDING') RETURNING creation_order",
        )?
        .query_row(
            params![project, id, task.payload, serde_json::to_vec(&task.scope)?],
            |row| row.get(0),
        )?;
    Ok((id, order))
}

pub(super) fn connect(db: &Connection, project: &str, source: &str, target: &str) -> Result<()> {
    db.prepare_cached(
        "INSERT INTO dependencies(project_id, task_id, depends_on) VALUES (?1,?2,?3)",
    )?
    .execute([project, target, source])?;
    Ok(())
}

pub(super) fn insert_name(
    db: &Connection,
    project: &str,
    task: &str,
    name: Option<&str>,
) -> Result<()> {
    if let Some(name) = name {
        if name.trim().is_empty()
            || name.chars().count() > 120
            || name.chars().any(char::is_control)
        {
            return Err(Rejection::InvalidName.into());
        }
        db.prepare_cached("INSERT INTO task_names(project_id,task_id,name) VALUES (?1,?2,?3)")?
            .execute([project, task, name])?;
    }
    Ok(())
}

impl Store {
    /// A complete but unrepresentable envelope still consumes its replay
    /// key. A digest array never aliases the ordinary NewTask object.
    pub(crate) fn reject_add_task(
        &mut self,
        call: Call<'_>,
        digest: [u8; 32],
        reason: Rejection,
    ) -> Result<TaskCreated> {
        self.write::<_, fn(&mut Schedule)>(call, Role::Admin, "AddTask", &digest, |_, _, _| {
            Err(reason.into())
        })
    }

    pub fn add_task(&mut self, call: Call<'_>, task: &NewTask) -> Result<TaskCreated> {
        self.add_named_task(call, task, None)
    }

    pub fn add_named_task(
        &mut self,
        call: Call<'_>,
        task: &NewTask,
        name: Option<&str>,
    ) -> Result<TaskCreated> {
        // Unnamed requests keep the original NewTask fingerprint.
        #[derive(Serialize)]
        struct Creation<'a> {
            #[serde(flatten)]
            task: &'a NewTask,
            #[serde(skip_serializing_if = "Option::is_none")]
            name: Option<&'a str>,
        }
        self.write(
            call,
            Role::Admin,
            "AddTask",
            &Creation { task, name },
            |db, schedule, _| {
                validate(db, call.project, task)?;
                for id in &task.depends_on {
                    // The scheduling index excludes DELETED and REPLACED history.
                    if schedule.and_then(|s| s.node(id)).is_none() {
                        return Err(Rejection::MissingPrerequisite(id.clone()).into());
                    }
                }
                bump_graph(db, call.project)?;
                let (id, order) = insert_node(db, call.project, task)?;
                insert_name(db, call.project, &id, name)?;
                metrics::added(db, call.project, schedule, &id, &task.depends_on)?;
                for dep in &task.depends_on {
                    connect(db, call.project, dep, &id)?;
                }
                Ok((
                    TaskCreated {
                        task_id: id.clone(),
                        status: Status::Pending,
                    },
                    move |schedule: &mut Schedule| schedule.apply_add(id, order, &task.depends_on),
                ))
            },
        )
    }

    /// Retain task history, original edges and any unfinished input bindings.
    /// Only the active graph and queue lose the deleted node.
    pub fn delete_task(
        &mut self,
        call: Call<'_>,
        task: &str,
        expected_node_version: Option<u64>,
    ) -> Result<TaskDeleted> {
        self.write(
            call,
            Role::Admin,
            "DeleteTask",
            &(task, expected_node_version),
            |db, schedule, _| {
                let schedule = schedule.ok_or(Rejection::MissingTask)?;
                let node = schedule.node(task).ok_or(Rejection::MissingTask)?;
                let mut blockers: Vec<_> = schedule.dependents(task).map(str::to_owned).collect();
                blockers.sort_unstable();
                if let Some(expected) = expected_node_version {
                    let version: u64 = db.query_row(
                        "SELECT node_version FROM tasks WHERE project_id=?1 AND task_id=?2",
                        [call.project, task],
                        |r| r.get(0),
                    )?;
                    if version != expected {
                        if !blockers.is_empty() {
                            return Err(Rejection::StaleDeletion {
                                status: node.status,
                                successors: blockers,
                            }
                            .into());
                        }
                        return Err(if node.status == Status::Failed {
                            Rejection::StaleFailure
                        } else {
                            Rejection::StaleNode
                        }
                        .into());
                    }
                }
                if !matches!(node.status, Status::Pending | Status::Failed) {
                    return Err(Rejection::NotDeletable {
                        status: node.status,
                        successors: blockers,
                    }
                    .into());
                }
                if !blockers.is_empty() {
                    return Err(Rejection::HasDependents(blockers).into());
                }
                if node.status == Status::Failed && expected_node_version.is_none() {
                    return Err(Rejection::StaleFailure.into());
                }
                db.execute(
                    "UPDATE tasks SET status='DELETED',node_version=node_version+1
                     WHERE project_id=?1 AND task_id=?2",
                    [call.project, task],
                )?;
                metrics::dequeue(db, call.project, task)?;
                bump_graph(db, call.project)?;
                Ok((
                    TaskDeleted {
                        task_id: task.to_owned(),
                        status: Status::Deleted,
                    },
                    move |schedule: &mut Schedule| schedule.apply_delete(task),
                ))
            },
        )
    }

    /// Terminate the active lease of a RUNNING task and mark it FAILED without
    /// automatic retry so downstream tasks remain intact for export/rebuild.
    pub fn cancel_task(
        &mut self,
        call: Call<'_>,
        task: &str,
        reason: Option<&str>,
    ) -> Result<TaskCancelled> {
        self.write(
            call,
            Role::Admin,
            "CancelTask",
            &(task, reason),
            |db, _, now| {
                let reason = match reason {
                    Some(text) if text.trim().is_empty() => {
                        return Err(Rejection::InvalidFailure.into());
                    }
                    Some(text) => text,
                    None => "Cancelled by administrator",
                };
                let expired = leases::expire(db, call.project, now)?;
                let status: Option<Status> = db
                    .query_row(
                        "SELECT status FROM tasks WHERE project_id=?1 AND task_id=?2",
                        [call.project, task],
                        |r| r.get(0),
                    )
                    .optional()?;
                match status {
                    None => return Err(Rejection::MissingTask.into()),
                    Some(Status::Running) => (),
                    Some(_) => return Err(Rejection::NotRunning.into()),
                }
                let updated = db.execute(
                    "UPDATE attempts SET outcome='FAILURE', ended_at=?3, reason=?4, help_request=NULL
                     WHERE project_id=?1 AND task_id=?2 AND ended_at IS NULL",
                    params![call.project, task, now, reason],
                )?;
                if updated != 1 {
                    return Err(Rejection::NotRunning.into());
                }
                let node_version: u64 = db.query_row(
                    "UPDATE tasks SET status='FAILED', node_version=node_version+1
                     WHERE project_id=?1 AND task_id=?2 AND status='RUNNING'
                     RETURNING node_version",
                    [call.project, task],
                    |r| r.get(0),
                )?;
                let cancelled_id = task.to_owned();
                let project = call.project.to_owned();
                Ok((
                    TaskCancelled {
                        task_id: cancelled_id.clone(),
                        status: Status::Failed,
                        node_version,
                    },
                    move |schedule: &mut Schedule| {
                        for update in expired {
                            update.publish(&project, schedule);
                        }
                        schedule.apply_release(cancelled_id, Status::Failed);
                    },
                ))
            },
        )
    }
}

/// A path grant includes that path and its descendants, with a component
/// boundary. An empty path list means the whole artifact. Read and write
/// permissions are independent and can each span several grants.
pub(super) fn covers(scope: &[Grant], child: &Grant) -> bool {
    if child.paths.is_empty() {
        return allows(scope, &child.id, child.access, None);
    }
    child
        .paths
        .iter()
        .all(|path| allows(scope, &child.id, child.access, Some(path)))
}

/// Use the same scope rules for split validation, delivery and local
/// working copies. None requests the whole resource, never just a subtree.
pub(crate) fn allows(scope: &[Grant], id: &str, access: Access, path: Option<&str>) -> bool {
    scope
        .iter()
        .filter(|p| p.id == id && p.access == access)
        .any(|p| {
            p.paths.is_empty()
                || path.is_some_and(|path| {
                    p.paths.iter().any(|prefix| {
                        path == prefix
                            || path
                                .strip_prefix(prefix)
                                .is_some_and(|tail| tail.starts_with('/'))
                    })
                })
        })
}
