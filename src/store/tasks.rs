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

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub priority: i32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}

impl TaskOptions {
    pub fn is_default(&self) -> bool {
        self.timeout_ms.is_none() && self.priority == 0 && self.tags.is_empty()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProposedTask {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(flatten)]
    pub task: NewTask,
    #[serde(flatten, default)]
    pub options: TaskOptions,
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

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskRetried {
    pub task_id: String,
    pub status: Status,
    pub node_version: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct TaskUpdate {
    pub expected_node_version: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub clear_name: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<Vec<u8>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<Vec<Grant>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub depends_on: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub clear_timeout_ms: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskUpdated {
    pub task_id: String,
    pub status: Status,
    pub node_version: u64,
    pub graph_version: u64,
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

pub(super) fn validate_tags(tags: &[String]) -> Result<std::collections::BTreeSet<String>> {
    const MAX_TAGS: usize = 32;
    const MAX_TAG_CHARS: usize = 64;
    let mut set = std::collections::BTreeSet::new();
    for tag in tags {
        if tag.trim().is_empty()
            || tag.chars().count() > MAX_TAG_CHARS
            || tag.chars().any(char::is_control)
        {
            return Err(Rejection::InvalidPayload.into());
        }
        set.insert(tag.clone());
    }
    if set.len() > MAX_TAGS {
        return Err(Rejection::InvalidPayload.into());
    }
    Ok(set)
}

pub(super) fn validate_options(options: &TaskOptions) -> Result<()> {
    if let Some(ms) = options.timeout_ms
        && (ms == 0 || ms > i64::MAX as u64)
    {
        return Err(Rejection::InvalidPayload.into());
    }
    validate_tags(&options.tags)?;
    Ok(())
}

pub(super) fn insert_options(
    db: &Connection,
    project: &str,
    task: &str,
    options: &TaskOptions,
) -> Result<()> {
    validate_options(options)?;
    if let Some(ms) = options.timeout_ms {
        db.prepare_cached(
            "INSERT INTO task_options(project_id, task_id, timeout_ms) VALUES (?1, ?2, ?3)
             ON CONFLICT(project_id, task_id) DO UPDATE SET timeout_ms=excluded.timeout_ms",
        )?
        .execute(params![project, task, ms as i64])?;
    }
    if options.priority != 0 || !options.tags.is_empty() {
        let canonical: Vec<String> = validate_tags(&options.tags)?.into_iter().collect();
        db.prepare_cached(
            "INSERT INTO task_scheduling(project_id, task_id, priority, tags) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(project_id, task_id) DO UPDATE SET priority=excluded.priority, tags=excluded.tags",
        )?
        .execute(params![
            project,
            task,
            i64::from(options.priority),
            serde_json::to_vec(&canonical)?
        ])?;
    }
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
        self.add_task_with_options(call, task, name, &TaskOptions::default())
    }

    pub fn add_task_with_options(
        &mut self,
        call: Call<'_>,
        task: &NewTask,
        name: Option<&str>,
        options: &TaskOptions,
    ) -> Result<TaskCreated> {
        // Unnamed requests with default options keep the original NewTask fingerprint.
        #[derive(Serialize)]
        struct Creation<'a> {
            #[serde(flatten)]
            task: &'a NewTask,
            #[serde(skip_serializing_if = "Option::is_none")]
            name: Option<&'a str>,
            #[serde(flatten)]
            options: &'a TaskOptions,
        }
        self.write(
            call,
            Role::Admin,
            "AddTask",
            &Creation {
                task,
                name,
                options,
            },
            |db, schedule, _| {
                validate(db, call.project, task)?;
                validate_options(options)?;
                for id in &task.depends_on {
                    // The scheduling index excludes DELETED and REPLACED history.
                    if schedule.and_then(|s| s.node(id)).is_none() {
                        return Err(Rejection::MissingPrerequisite(id.clone()).into());
                    }
                }
                bump_graph(db, call.project)?;
                let (id, order) = insert_node(db, call.project, task)?;
                insert_name(db, call.project, &id, name)?;
                insert_options(db, call.project, &id, options)?;
                metrics::added(db, call.project, schedule, &id, &task.depends_on)?;
                for dep in &task.depends_on {
                    connect(db, call.project, dep, &id)?;
                }
                let priority = options.priority;
                let tag_set = validate_tags(&options.tags)?;
                Ok((
                    TaskCreated {
                        task_id: id.clone(),
                        status: Status::Pending,
                    },
                    move |schedule: &mut Schedule| {
                        schedule.apply_add_with_scheduling(
                            id,
                            order,
                            &task.depends_on,
                            priority,
                            tag_set,
                        )
                    },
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

    /// Re-open a FAILED task in-place without disturbing its ID or downstream
    /// dependents, optionally attaching human guidance and extra attempt budget.
    pub fn retry_task(
        &mut self,
        call: Call<'_>,
        task: &str,
        expected_node_version: u64,
        extra_attempts: Option<u32>,
        hint: Option<&str>,
    ) -> Result<TaskRetried> {
        let attempts = extra_attempts.unwrap_or(1);
        self.write(
            call,
            Role::Admin,
            "RetryTask",
            &(task, expected_node_version, attempts, hint),
            |db, schedule, now| {
                if attempts == 0 || hint.is_some_and(|s| s.trim().is_empty()) {
                    return Err(Rejection::InvalidFailure.into());
                }
                let expired = leases::expire(db, call.project, now)?;
                let schedule = schedule.ok_or(Rejection::MissingTask)?;
                let node = schedule.node(task).ok_or(Rejection::MissingTask)?;
                let expired_to_failed = expired
                    .iter()
                    .any(|u| u.id == task && u.status == Status::Failed);
                if node.status != Status::Failed && !expired_to_failed {
                    return Err(Rejection::StaleFailure.into());
                }
                let version: u64 = db.query_row(
                    "SELECT node_version FROM tasks WHERE project_id=?1 AND task_id=?2",
                    [call.project, task],
                    |r| r.get(0),
                )?;
                if version != expected_node_version {
                    return Err(Rejection::StaleFailure.into());
                }
                let next_version: u64 = db.query_row(
                    "UPDATE tasks SET status='PENDING', node_version=node_version+1
                     WHERE project_id=?1 AND task_id=?2 AND status='FAILED' AND node_version=?3
                     RETURNING node_version",
                    params![call.project, task, expected_node_version],
                    |r| r.get(0),
                )?;
                db.execute(
                    "INSERT INTO task_retry_overrides(project_id, task_id, retry_node_version, attempt_limit, hint)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(project_id, task_id) DO UPDATE SET
                       retry_node_version=excluded.retry_node_version,
                       attempt_limit=excluded.attempt_limit,
                       hint=excluded.hint",
                    params![call.project, task, next_version, attempts, hint],
                )?;
                metrics::enqueue(db, call.project, task)?;
                let retried_id = task.to_owned();
                let project = call.project.to_owned();
                Ok((
                    TaskRetried {
                        task_id: retried_id.clone(),
                        status: Status::Pending,
                        node_version: next_version,
                    },
                    move |schedule: &mut Schedule| {
                        for update in expired {
                            update.publish(&project, schedule);
                        }
                        schedule.apply_retry(retried_id);
                    },
                ))
            },
        )
    }

    /// Edit a PENDING task in-place (name, payload, scope, or direct dependencies)
    /// while preserving its ID and downstream dependents.
    pub fn update_task(
        &mut self,
        call: Call<'_>,
        task: &str,
        update: &TaskUpdate,
    ) -> Result<TaskUpdated> {
        self.write(
            call,
            Role::Admin,
            "UpdateTask",
            &(task, update),
            |db, schedule, _| {
                if update.clear_name && update.name.is_some() {
                    return Err(Rejection::InvalidName.into());
                }
                if update.clear_timeout_ms && update.timeout_ms.is_some() {
                    return Err(Rejection::InvalidPayload.into());
                }
                if let Some(ms) = update.timeout_ms
                    && (ms == 0 || ms > i64::MAX as u64)
                {
                    return Err(Rejection::InvalidPayload.into());
                }
                if update.name.is_none()
                    && !update.clear_name
                    && update.payload.is_none()
                    && update.scope.is_none()
                    && update.depends_on.is_none()
                    && update.timeout_ms.is_none()
                    && !update.clear_timeout_ms
                    && update.priority.is_none()
                    && update.tags.is_none()
                {
                    return Err(Rejection::InvalidPayload.into());
                }
                let schedule = schedule.ok_or(Rejection::MissingTask)?;
                let node = schedule.node(task).ok_or(Rejection::MissingTask)?;
                if node.status != Status::Pending {
                    return Err(Rejection::NotPending.into());
                }
                let version: u64 = db.query_row(
                    "SELECT node_version FROM tasks WHERE project_id=?1 AND task_id=?2",
                    [call.project, task],
                    |r| r.get(0),
                )?;
                if version != update.expected_node_version {
                    return Err(Rejection::StaleNode.into());
                }
                if let Some(payload) = &update.payload
                    && !crate::json::valid(payload)
                {
                    return Err(Rejection::InvalidPayload.into());
                }
                if let Some(scope) = &update.scope {
                    check_scope(db, call.project, scope)?;
                }
                if let Some(name) = &update.name
                    && (name.trim().is_empty()
                        || name.chars().count() > 120
                        || name.chars().any(char::is_control))
                {
                    return Err(Rejection::InvalidName.into());
                }
                let validated_tags = update
                    .tags
                    .as_deref()
                    .map(validate_tags)
                    .transpose()?;
                if let Some(deps) = &update.depends_on {
                    let mut seen = HashSet::new();
                    for id in deps {
                        if !seen.insert(id) {
                            return Err(Rejection::DuplicatePrerequisite(id.clone()).into());
                        }
                        if schedule.node(id).is_none() {
                            return Err(Rejection::MissingPrerequisite(id.clone()).into());
                        }
                    }
                    if schedule.creates_cycle(task, deps) {
                        return Err(Rejection::Cycle.into());
                    }
                }
                if let Some(payload) = &update.payload {
                    db.execute(
                        "UPDATE tasks SET payload=?3 WHERE project_id=?1 AND task_id=?2",
                        params![call.project, task, payload],
                    )?;
                }
                if let Some(scope) = &update.scope {
                    db.execute(
                        "UPDATE tasks SET scope=?3 WHERE project_id=?1 AND task_id=?2",
                        params![call.project, task, serde_json::to_vec(scope)?],
                    )?;
                }
                if update.clear_name {
                    db.execute(
                        "DELETE FROM task_names WHERE project_id=?1 AND task_id=?2",
                        [call.project, task],
                    )?;
                } else if let Some(name) = &update.name {
                    db.execute(
                        "INSERT INTO task_names(project_id, task_id, name) VALUES (?1, ?2, ?3)
                         ON CONFLICT(project_id, task_id) DO UPDATE SET name=excluded.name",
                        [call.project, task, name.as_str()],
                    )?;
                }
                if let Some(deps) = &update.depends_on {
                    let was_ready = node.remaining == 0;
                    let now_ready = deps
                        .iter()
                        .all(|d| schedule.node(d).is_some_and(|n| n.status == Status::Done));
                    db.execute(
                        "DELETE FROM dependencies WHERE project_id=?1 AND task_id=?2
                         AND depends_on IN (
                             SELECT task_id FROM tasks
                             WHERE project_id=?1 AND status NOT IN ('DELETED','REPLACED')
                         )",
                        [call.project, task],
                    )?;
                    for dep in deps {
                        connect(db, call.project, dep, task)?;
                    }
                    if was_ready && !now_ready {
                        metrics::dequeue(db, call.project, task)?;
                    } else if !was_ready && now_ready {
                        metrics::enqueue(db, call.project, task)?;
                    }
                }
                if update.clear_timeout_ms {
                    db.execute(
                        "UPDATE task_options SET timeout_ms=NULL WHERE project_id=?1 AND task_id=?2",
                        [call.project, task],
                    )?;
                } else if let Some(ms) = update.timeout_ms {
                    db.execute(
                        "INSERT INTO task_options(project_id, task_id, timeout_ms) VALUES (?1, ?2, ?3)
                         ON CONFLICT(project_id, task_id) DO UPDATE SET timeout_ms=excluded.timeout_ms",
                        params![call.project, task, ms as i64],
                    )?;
                }
                if update.priority.is_some() || validated_tags.is_some() {
                    let next_priority = update.priority.unwrap_or(node.priority);
                    let next_tags_set = validated_tags
                        .clone()
                        .unwrap_or_else(|| node.tags.clone());
                    let next_tags: Vec<String> = next_tags_set.into_iter().collect();
                    db.execute(
                        "INSERT INTO task_scheduling(project_id, task_id, priority, tags) VALUES (?1, ?2, ?3, ?4)
                         ON CONFLICT(project_id, task_id) DO UPDATE SET priority=excluded.priority, tags=excluded.tags",
                        params![
                            call.project,
                            task,
                            i64::from(next_priority),
                            serde_json::to_vec(&next_tags)?
                        ],
                    )?;
                }
                let next_version: u64 = db.query_row(
                    "UPDATE tasks SET node_version=node_version+1
                     WHERE project_id=?1 AND task_id=?2 AND status='PENDING'
                     RETURNING node_version",
                    [call.project, task],
                    |r| r.get(0),
                )?;
                bump_graph(db, call.project)?;
                let graph_version: u64 = db.query_row(
                    "SELECT graph_version FROM projects WHERE project_id=?1",
                    [call.project],
                    |r| r.get(0),
                )?;
                let updated_id = task.to_owned();
                let new_deps = update.depends_on.clone();
                let sched_update = (update.priority.is_some() || validated_tags.is_some()).then(
                    || {
                        (
                            update.priority.unwrap_or(node.priority),
                            validated_tags.unwrap_or_else(|| node.tags.clone()),
                        )
                    },
                );
                Ok((
                    TaskUpdated {
                        task_id: updated_id.clone(),
                        status: Status::Pending,
                        node_version: next_version,
                        graph_version,
                    },
                    move |schedule: &mut Schedule| {
                        if let Some(deps) = new_deps {
                            schedule.apply_update_deps(&updated_id, &deps);
                        }
                        if let Some((priority, tags)) = sched_update {
                            schedule.set_scheduling(&updated_id, priority, tags);
                        }
                    },
                ))
            },
        )
    }

    pub(crate) fn reject_update_task(
        &mut self,
        call: Call<'_>,
        digest: [u8; 32],
        reason: Rejection,
    ) -> Result<TaskUpdated> {
        self.write::<_, fn(&mut Schedule)>(call, Role::Admin, "UpdateTask", &digest, |_, _, _| {
            Err(reason.into())
        })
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
