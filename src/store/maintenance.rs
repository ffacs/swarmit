//! A timer reserves one review. Only the writer knows which immutable
//! snapshot belongs to that invocation. It runs no agent inside a transaction.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::*;

#[derive(Debug)]
pub struct MaintenanceJob {
    invocation_id: String,
    input: Arc<MaintenanceInput>,
}

impl MaintenanceJob {
    pub fn input(&self) -> &MaintenanceInput {
        &self.input
    }
}

#[derive(Debug, Serialize)]
pub struct MaintenanceInput {
    pub project_id: String,
    pub graph: GraphView,
    pub task_history: Vec<TaskStatus>,
    pub executions: Vec<Execution>,
}

#[derive(Debug, Serialize)]
pub struct Execution {
    pub task_id: String,
    pub node_version: u64,
    pub attempt_no: u32,
    pub outcome: Option<String>,
    pub reason: Option<String>,
    pub help_request: Option<String>,
    pub ended_at: Option<i64>,
    pub delivery_id: Option<String>,
    pub snapshot_id: Option<String>,
    pub integrated_revision: Option<String>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceProposal {
    pub operations: Vec<Operation>,
    /// Additional tasks behind a decision, including those being kept.
    #[serde(default)]
    pub relied_on: Vec<String>,
    #[serde(default)]
    pub artifacts: Vec<String>,
    /// When true, validate only referenced node versions and artifact revisions
    /// instead of aborting on unrelated global graph_version increments.
    #[serde(default)]
    pub node_scoped: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum Operation {
    AddNode {
        node: ProposedTask,
    },
    RemoveNode {
        task_id: String,
    },
    AddEdge {
        task_id: String,
        depends_on: String,
    },
    RemoveEdge {
        task_id: String,
        depends_on: String,
    },
    /// Edit a PENDING task's metadata, payload, scope, or scheduling options in-place.
    UpdateNode {
        task_id: String,
        #[serde(default)]
        name: Option<String>,
        #[serde(default)]
        payload: Option<Vec<u8>>,
        #[serde(default)]
        scope: Option<Vec<Grant>>,
        #[serde(default)]
        timeout_ms: Option<u64>,
        #[serde(default)]
        priority: Option<i32>,
        #[serde(default)]
        tags: Option<Vec<String>>,
    },
    /// Re-open a FAILED task in-place with optional guidance and extra attempt budget.
    RetryNode {
        task_id: String,
        #[serde(default)]
        extra_attempts: Option<u32>,
        #[serde(default)]
        hint: Option<String>,
    },
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MaintenanceResult {
    Applied { mapping: BTreeMap<String, String> },
    Discarded(Rejection),
    Abandoned,
}

impl Store {
    /// A single cadence per project, including between reviews. Dropping
    /// the driver's guard lets a replacement timer register after shutdown.
    pub(crate) fn register_timer(&mut self, project: &str) -> Result<std::sync::Arc<()>> {
        if !self.schedules.contains_key(project) {
            return Err(Error::UnknownProject);
        }
        let timer = self.maintenance_timers.entry(project.into()).or_default();
        if timer.upgrade().is_some() {
            return Err(Error::TimerActive);
        }
        let guard = std::sync::Arc::new(());
        *timer = std::sync::Arc::downgrade(&guard);
        Ok(guard)
    }

    /// Called only by the maintenance timer. An overlapping tick is skipped.
    pub fn start_maintenance(&mut self, project: &str) -> Result<Option<MaintenanceJob>> {
        let now = self.reclaim_due(project)?;
        let tx = self.db.transaction()?;
        let invocation_id = uuid::Uuid::new_v4().to_string();
        if tx.execute(
            "INSERT INTO maintenance_runs(project_id,invocation_id,started_at)
             SELECT project_id,?2,?3 FROM projects WHERE project_id=?1
             ON CONFLICT(project_id) WHERE result IS NULL DO NOTHING",
            params![project, invocation_id, now],
        )? == 0
        {
            return Ok(None);
        }
        let input = match self.maintenance_inputs.get(project) {
            Some(input) => input.clone(),
            None => Arc::new(MaintenanceInput::capture(&tx, project)?),
        };
        tx.commit()?;
        if !self.maintenance_inputs.contains_key(project) && input.cacheable() {
            self.maintenance_inputs
                .insert(project.into(), input.clone());
        }
        self.notify_waiters(project);
        Ok(Some(MaintenanceJob {
            invocation_id,
            input,
        }))
    }

    /// None closes a cancelled, timed-out or malformed invocation. No review
    /// result schedules another run. A committed outcome survives restart.
    pub fn finish_maintenance(
        &mut self,
        job: &MaintenanceJob,
        proposal: Option<&MaintenanceProposal>,
    ) -> Result<MaintenanceResult> {
        let project = &job.input.project_id;
        let key = [project, &job.invocation_id];
        let mut tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let saved = tx
            .query_row(
                "SELECT result FROM maintenance_runs WHERE project_id=?1 AND invocation_id=?2",
                key,
                |r| r.get::<_, Option<Vec<u8>>>(0),
            )
            .optional()?;
        match saved {
            None => return Ok(MaintenanceResult::Abandoned),
            Some(Some(bytes)) => return Ok(serde_json::from_slice(&bytes)?),
            Some(None) => (),
        }
        let now = observe_time(&tx, (self.clock)())?;
        let expired = leases::expire(&tx, project, now)?;
        let mut publication = None;
        let result = if let Some(proposal) = proposal {
            let mut sp = tx.savepoint()?;
            let result = match stage(&sp, &job.input, proposal, &self.schedules[project]) {
                Ok((mapping, next)) => {
                    publication = next;
                    MaintenanceResult::Applied { mapping }
                }
                Err(Error::Rejected(reason)) => {
                    sp.rollback()?;
                    MaintenanceResult::Discarded(reason)
                }
                Err(error) => return Err(error),
            };
            sp.commit()?;
            result
        } else {
            MaintenanceResult::Abandoned
        };
        tx.execute(
            "UPDATE maintenance_runs SET result=?3 WHERE project_id=?1 AND invocation_id=?2",
            params![project, job.invocation_id, serde_json::to_vec(&result)?],
        )?;
        tx.commit()?;
        self.observed_at = now;
        if !expired.is_empty() || publication.is_some() {
            self.maintenance_inputs.remove(project);
        }
        let schedule = self
            .schedules
            .get_mut(project)
            .expect("reviewed project exists");
        for update in expired {
            update.publish(project, schedule);
        }
        if let Some(next) = publication {
            *schedule = next;
        }
        self.notify_waiters(project);
        self.notify_status(project);
        self.try_cleanup_uploads(project);
        Ok(result)
    }
}

impl MaintenanceInput {
    // Keep at most one unchanged snapshot per project. Avoid retaining
    // large inline results or failure logs between reviews.
    fn cacheable(&self) -> bool {
        const MAX_INLINE: usize = 8 * 1024 * 1024;
        let task_bytes = self
            .graph
            .tasks
            .values()
            .map(|t| t.payload.len() + t.outputs.as_ref().map_or(0, Vec::len));
        let failure_bytes = self.executions.iter().map(|e| {
            e.reason.as_ref().map_or(0, String::len)
                + e.help_request.as_ref().map_or(0, String::len)
        });
        task_bytes.chain(failure_bytes).sum::<usize>() <= MAX_INLINE
    }

    fn capture(tx: &Connection, project: &str) -> Result<Self> {
        let mut attempts = tx.prepare(
            "SELECT a.task_id,a.node_version,a.attempt_no,a.outcome,a.reason,a.help_request,
                    a.ended_at,d.delivery_id,s.snapshot_id,i.snapshot_id
             FROM attempts a LEFT JOIN deliveries d USING(project_id,lease_id)
             LEFT JOIN attempt_snapshots s USING(project_id,lease_id)
             LEFT JOIN integrated_deliveries i ON i.project_id=a.project_id AND i.delivery_id=d.delivery_id
             WHERE a.project_id=?1 ORDER BY a.task_id,a.node_version",
        )?;
        let executions = attempts
            .query_map([project], |r| {
                Ok(Execution {
                    task_id: r.get(0)?,
                    node_version: r.get(1)?,
                    attempt_no: r.get(2)?,
                    outcome: r.get(3)?,
                    reason: r.get(4)?,
                    help_request: r.get(5)?,
                    ended_at: r.get(6)?,
                    delivery_id: r.get(7)?,
                    snapshot_id: r.get(8)?,
                    integrated_revision: r.get(9)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        drop(attempts);
        Ok(Self {
            project_id: project.into(),
            graph: GraphView::capture(tx, project)?,
            task_history: status::tasks(tx, project)?,
            executions,
        })
    }
}

fn preconditions(
    db: &Connection,
    input: &MaintenanceInput,
    proposal: &MaintenanceProposal,
) -> Result<()> {
    let project = &input.project_id;
    if !proposal.node_scoped {
        let version: u64 = db.query_row(
            "SELECT graph_version FROM projects WHERE project_id=?1",
            [project],
            |r| r.get(0),
        )?;
        if version != input.graph.graph_version {
            return Err(Rejection::StaleGraph.into());
        }
    }
    let mut local = BTreeSet::new();
    let mut references = BTreeSet::new();
    let mut artifacts: BTreeSet<&str> = proposal.artifacts.iter().map(String::as_str).collect();
    for op in &proposal.operations {
        match op {
            Operation::AddNode { node } => {
                if node.id.trim().is_empty() || !local.insert(node.id.as_str()) {
                    return Err(Rejection::InvalidLocalId(node.id.clone()).into());
                }
                references.extend(node.task.depends_on.iter().map(String::as_str));
                artifacts.extend(node.task.scope.iter().map(|g| g.id.as_str()));
            }
            Operation::RemoveNode { task_id } => {
                // A create-and-delete pair has no place in a committed
                // mapping. Only leaves present in the input may be retired.
                if !input.graph.tasks.contains_key(task_id) {
                    return Err(Rejection::MissingTask.into());
                }
                references.insert(task_id.as_str());
            }
            Operation::AddEdge {
                task_id,
                depends_on,
            }
            | Operation::RemoveEdge {
                task_id,
                depends_on,
            } => {
                // Forward references belong to node declarations. Explicit
                // edits operate on endpoints already introduced in the batch.
                if !input.graph.tasks.contains_key(task_id) && !local.contains(task_id.as_str()) {
                    return Err(Rejection::MissingTask.into());
                }
                if !input.graph.tasks.contains_key(depends_on)
                    && !local.contains(depends_on.as_str())
                {
                    return Err(Rejection::MissingPrerequisite(depends_on.clone()).into());
                }
                references.extend([task_id.as_str(), depends_on.as_str()]);
            }
            Operation::UpdateNode { task_id, scope, .. } => {
                if !input.graph.tasks.contains_key(task_id) {
                    return Err(Rejection::MissingTask.into());
                }
                references.insert(task_id.as_str());
                if let Some(grants) = scope {
                    artifacts.extend(grants.iter().map(|g| g.id.as_str()));
                }
            }
            Operation::RetryNode { task_id, .. } => {
                if !input.graph.tasks.contains_key(task_id) {
                    return Err(Rejection::MissingTask.into());
                }
                references.insert(task_id.as_str());
            }
        }
    }
    for task in &input.task_history {
        if local.contains(task.task_id.as_str()) {
            return Err(Rejection::InvalidLocalId(task.task_id.clone()).into());
        }
    }
    if proposal.node_scoped {
        for &id in &local {
            let exists: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks WHERE project_id=?1 AND task_id=?2)",
                [project, id],
                |r| r.get(0),
            )?;
            if exists {
                return Err(Rejection::InvalidLocalId(id.to_owned()).into());
            }
        }
    }
    references.retain(|id| !local.contains(id));
    references.extend(proposal.relied_on.iter().map(String::as_str));
    input.graph.check(db, project, &references, &artifacts)
}

fn stage(
    db: &Connection,
    input: &MaintenanceInput,
    proposal: &MaintenanceProposal,
    previous: &Schedule,
) -> Result<(BTreeMap<String, String>, Option<Schedule>)> {
    preconditions(db, input, proposal)?;
    let project = &input.project_id;
    // Allocate all permanent IDs first so a new node may name a later
    // declaration as its prerequisite. Apply edits in proposal order.
    let mut mapping = BTreeMap::new();
    for op in &proposal.operations {
        if let Operation::AddNode { node } = op {
            tasks::validate(db, project, &node.task)?;
            tasks::validate_options(&node.options)?;
            let (id, _) = tasks::insert_node(db, project, &node.task)?;
            tasks::insert_name(db, project, &id, node.name.as_deref())?;
            tasks::insert_options(db, project, &id, &node.options)?;
            mapping.insert(node.id.clone(), id);
        }
    }
    let mut touched = BTreeSet::new();
    let mut mutated_in_place = BTreeSet::new();
    let mut retried = BTreeSet::new();
    let mut removed = BTreeSet::new();
    for op in &proposal.operations {
        let target = match op {
            Operation::AddNode { node } => &node.id,
            Operation::RemoveNode { task_id }
            | Operation::AddEdge { task_id, .. }
            | Operation::RemoveEdge { task_id, .. }
            | Operation::UpdateNode { task_id, .. }
            | Operation::RetryNode { task_id, .. } => task_id,
        };
        if removed.contains(target) {
            return Err(Rejection::MissingTask.into());
        }
        if let Some(task) = input.graph.tasks.get(target) {
            if matches!(op, Operation::RetryNode { .. }) {
                if task.status != Status::Failed || retried.contains(target.as_str()) {
                    return Err(Rejection::StaleFailure.into());
                }
            } else if task.status != Status::Pending && !retried.contains(target.as_str()) {
                return Err(Rejection::NotPending.into());
            }
            touched.insert(target);
        }
        let id = mapping.get(target).unwrap_or(target);
        let edge = |source: &String, add: bool| -> Result<()> {
            if removed.contains(source) {
                return Err(Rejection::MissingPrerequisite(source.clone()).into());
            }
            let source = mapping.get(source).unwrap_or(source);
            if id == source {
                return Err(Rejection::Cycle.into());
            }
            if add {
                if db.execute(
                    "INSERT INTO dependencies(project_id,task_id,depends_on) VALUES (?1,?2,?3)
                     ON CONFLICT DO NOTHING",
                    [project, id, source],
                )? == 0
                {
                    return Err(Rejection::DuplicatePrerequisite(source.clone()).into());
                }
            } else if db.execute(
                "DELETE FROM dependencies WHERE project_id=?1 AND task_id=?2 AND depends_on=?3",
                [project, id, source],
            )? == 0
            {
                return Err(Rejection::MissingEdge.into());
            }
            Ok(())
        };
        match op {
            Operation::AddNode { node } => {
                for source in &node.task.depends_on {
                    edge(source, true)?;
                }
            }
            Operation::AddEdge { depends_on, .. } => edge(depends_on, true)?,
            Operation::RemoveEdge { depends_on, .. } => edge(depends_on, false)?,
            Operation::RemoveNode { .. } => {
                let mut children = db.prepare_cached(
                    "SELECT task_id FROM current_edges
                     WHERE project_id=?1 AND depends_on=?2 ORDER BY task_id",
                )?;
                let blockers: Vec<String> = children
                    .query_map([project, id], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?;
                if !blockers.is_empty() {
                    return Err(Rejection::HasDependents(blockers).into());
                }
                db.execute(
                    "UPDATE tasks SET status='DELETED' WHERE project_id=?1 AND task_id=?2",
                    [project, id],
                )?;
                removed.insert(target);
            }
            Operation::UpdateNode {
                name,
                payload,
                scope,
                timeout_ms,
                priority,
                tags,
                ..
            } => {
                if name.is_none()
                    && payload.is_none()
                    && scope.is_none()
                    && timeout_ms.is_none()
                    && priority.is_none()
                    && tags.is_none()
                {
                    return Err(Rejection::InvalidPayload.into());
                }
                if let Some(bytes) = payload {
                    if !crate::json::valid(bytes) {
                        return Err(Rejection::InvalidPayload.into());
                    }
                    db.execute(
                        "UPDATE tasks SET payload=?3 WHERE project_id=?1 AND task_id=?2",
                        params![project, id, bytes],
                    )?;
                }
                if let Some(grants) = scope {
                    tasks::check_scope(db, project, grants)?;
                    db.execute(
                        "UPDATE tasks SET scope=?3 WHERE project_id=?1 AND task_id=?2",
                        params![project, id, serde_json::to_vec(grants)?],
                    )?;
                }
                if let Some(label) = name {
                    if label.trim().is_empty()
                        || label.chars().count() > 120
                        || label.chars().any(char::is_control)
                    {
                        return Err(Rejection::InvalidName.into());
                    }
                    db.execute(
                        "INSERT INTO task_names(project_id,task_id,name) VALUES (?1,?2,?3)
                         ON CONFLICT(project_id,task_id) DO UPDATE SET name=excluded.name",
                        params![project, id, label],
                    )?;
                }
                if let Some(ms) = timeout_ms {
                    if *ms == 0 || *ms > i64::MAX as u64 {
                        return Err(Rejection::InvalidPayload.into());
                    }
                    db.execute(
                        "INSERT INTO task_options(project_id,task_id,timeout_ms) VALUES (?1,?2,?3)
                         ON CONFLICT(project_id,task_id) DO UPDATE SET timeout_ms=excluded.timeout_ms",
                        params![project, id, *ms as i64],
                    )?;
                }
                if priority.is_some() || tags.is_some() {
                    let cur: Option<(i32, Vec<u8>)> = db
                        .query_row(
                            "SELECT priority, tags FROM task_scheduling
                             WHERE project_id=?1 AND task_id=?2",
                            [project, id],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .optional()?;
                    let next_priority = priority.unwrap_or_else(|| cur.as_ref().map_or(0, |c| c.0));
                    let next_tags: Vec<String> = match tags {
                        Some(list) => tasks::validate_tags(list)?.into_iter().collect(),
                        None => cur
                            .as_ref()
                            .map(|c| serde_json::from_slice(&c.1))
                            .transpose()?
                            .unwrap_or_default(),
                    };
                    if next_priority == 0 && next_tags.is_empty() {
                        db.execute(
                            "DELETE FROM task_scheduling WHERE project_id=?1 AND task_id=?2",
                            [project, id],
                        )?;
                    } else {
                        db.execute(
                            "INSERT INTO task_scheduling(project_id,task_id,priority,tags)
                             VALUES (?1,?2,?3,?4)
                             ON CONFLICT(project_id,task_id) DO UPDATE SET
                               priority=excluded.priority, tags=excluded.tags",
                            params![project, id, next_priority, serde_json::to_vec(&next_tags)?],
                        )?;
                    }
                }
                mutated_in_place.insert(target.as_str());
            }
            Operation::RetryNode {
                extra_attempts,
                hint,
                ..
            } => {
                let attempts = extra_attempts.unwrap_or(1);
                if attempts == 0 || hint.as_deref().is_some_and(|s| s.trim().is_empty()) {
                    return Err(Rejection::InvalidFailure.into());
                }
                let next_version = input.graph.tasks[target].node_version + 1;
                db.execute(
                    "UPDATE tasks SET status='PENDING' WHERE project_id=?1 AND task_id=?2 AND status='FAILED'",
                    [project, id],
                )?;
                db.execute(
                    "INSERT INTO task_retry_overrides(project_id, task_id, retry_node_version, attempt_limit, hint)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(project_id, task_id) DO UPDATE SET
                       retry_node_version=excluded.retry_node_version,
                       attempt_limit=excluded.attempt_limit,
                       hint=excluded.hint",
                    params![project, id, next_version, attempts, hint.as_deref()],
                )?;
                retried.insert(target.as_str());
                mutated_in_place.insert(target.as_str());
            }
        }
    }
    if touched.is_empty() && mapping.is_empty() {
        return Ok((mapping, None));
    }
    // Validate the final graph, including paths through untouched tasks. One
    // replacement index publishes all queue changes, even for internal nodes.
    let next = match load_schedule(db, project) {
        Err(Error::Schedule(ScheduleError::Cycle)) => return Err(Rejection::Cycle.into()),
        result => result?,
    };
    let mut changed = !mapping.is_empty();
    let ready = |graph: &Schedule, id: &str| {
        graph
            .node(id)
            .is_some_and(|n| n.status == Status::Pending && n.remaining == 0)
    };
    for id in mapping.values() {
        if ready(&next, id) {
            metrics::enqueue(db, project, id)?;
        }
    }
    for id in touched {
        if mutated_in_place.contains(id.as_str())
            || next
                .node(id)
                .is_none_or(|n| n.dependencies.iter().ne(&input.graph.tasks[id].depends_on))
        {
            match (ready(previous, id), ready(&next, id)) {
                (false, true) => metrics::enqueue(db, project, id)?,
                (true, false) => metrics::dequeue(db, project, id)?,
                _ => (),
            }
            db.execute(
                "UPDATE tasks SET node_version=node_version+1 WHERE project_id=?1 AND task_id=?2",
                [project, id],
            )?;
            changed = true;
        }
    }
    if changed {
        tasks::bump_graph(db, project)?;
    }
    Ok((mapping, Some(next)))
}
