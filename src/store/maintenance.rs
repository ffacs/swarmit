//! A timer reserves one review. Only the writer knows which immutable
//! snapshot belongs to that invocation. It runs no agent inside a transaction.
use std::collections::{BTreeMap, BTreeSet};

use super::*;

#[derive(Debug)]
pub struct MaintenanceJob {
    invocation_id: String,
    input: MaintenanceInput,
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
    pub requirements: Vec<RequirementStatus>,
    pub pending_conflicts: Vec<Conflict>,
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
    pub requirements: Vec<String>,
    #[serde(default)]
    pub conflicts: Vec<ConflictReport>,
    #[serde(default)]
    pub artifacts: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum Operation {
    AddNode { node: ProposedTask },
    RemoveNode { task_id: String },
    AddEdge { task_id: String, depends_on: String },
    RemoveEdge { task_id: String, depends_on: String },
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
        let (requirements, task_history) =
            status::records(&tx, project, true, status::History::All)?;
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
        let input = MaintenanceInput {
            project_id: project.into(),
            graph: GraphView::capture(&tx, project)?,
            requirements,
            pending_conflicts: conflicts::pending(&tx, project)?,
            task_history,
            executions,
        };
        tx.commit()?;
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
            let result = match stage(&sp, &job.input, proposal) {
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
        self.try_cleanup_uploads(project);
        Ok(result)
    }
}

fn preconditions(
    db: &Connection,
    input: &MaintenanceInput,
    proposal: &MaintenanceProposal,
) -> Result<()> {
    let project = &input.project_id;
    let version: u64 = db.query_row(
        "SELECT graph_version FROM projects WHERE project_id=?1",
        [project],
        |r| r.get(0),
    )?;
    if version != input.graph.graph_version {
        return Err(Rejection::StaleGraph.into());
    }
    let reviewed: HashMap<_, _> = input
        .requirements
        .iter()
        .map(|r| (&r.requirement_id, &r.current))
        .collect();
    // A reuse-only plan commits new links without changing any graph, node
    // or requirement counter. Links and PLANNED commit together and are
    // immutable thereafter. Check the mutable planning fields as well.
    let mut lookup = db.prepare_cached(
        "SELECT version,state,next_retry_at,last_error,failure_id
         FROM current_requirements WHERE project_id=?1 AND requirement_id=?2",
    )?;
    let conflict_ids = proposal.conflicts.iter().flat_map(|c| &c.requirement_ids);
    for id in proposal.requirements.iter().chain(conflict_ids) {
        let expected = reviewed.get(id).ok_or(Rejection::MissingRequirement)?;
        let matches = lookup.query_row([project, id], |r| {
            Ok(r.get::<_, u64>(0)? == expected.version
                && r.get::<_, PlanningState>(1)? == expected.state
                && r.get::<_, Option<i64>>(2)? == expected.next_retry_at
                && r.get::<_, Option<String>>(3)? == expected.last_error
                && r.get::<_, Option<String>>(4)? == expected.failure_id)
        })?;
        if !matches {
            return Err(Rejection::StaleRequirement.into());
        }
    }
    let mut local = BTreeSet::new();
    let mut references = BTreeSet::new();
    let mut deletions = BTreeSet::new();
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
                deletions.insert(task_id.as_str());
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
        }
    }
    for task in &input.task_history {
        if local.contains(task.task_id.as_str()) {
            return Err(Rejection::InvalidLocalId(task.task_id.clone()).into());
        }
    }
    references.retain(|id| !local.contains(id));
    references.extend(proposal.relied_on.iter().map(String::as_str));
    input.graph.check(db, project, &references, &artifacts)?;
    if !deletions.is_empty() {
        // Newly submitted goals cannot be named in the review. Reuse can
        // still turn a seemingly obsolete leaf into a new plan's only task.
        let planned: BTreeSet<_> = input
            .requirements
            .iter()
            .flat_map(|r| {
                r.history
                    .iter()
                    .filter(|v| v.state == PlanningState::Planned)
                    .map(|v| (r.requirement_id.as_str(), v.version))
            })
            .collect();
        let mut links = db.prepare_cached(
            "SELECT requirement_id,version FROM plan_tasks WHERE project_id=?1 AND task_id=?2",
        )?;
        for id in deletions {
            let mut rows = links.query([project, id])?;
            while let Some(row) = rows.next()? {
                let requirement: String = row.get(0)?;
                if !planned.contains(&(requirement.as_str(), row.get(1)?)) {
                    return Err(Rejection::StaleRequirement.into());
                }
            }
        }
    }
    Ok(())
}

fn stage(
    db: &Connection,
    input: &MaintenanceInput,
    proposal: &MaintenanceProposal,
) -> Result<(BTreeMap<String, String>, Option<Schedule>)> {
    preconditions(db, input, proposal)?;
    let project = &input.project_id;
    conflicts::record(db, input, &proposal.conflicts)?;
    // Allocate all permanent IDs first so a new node may name a later
    // declaration as its prerequisite. Apply edits in proposal order.
    let mut mapping = BTreeMap::new();
    for op in &proposal.operations {
        if let Operation::AddNode { node } = op {
            tasks::validate(db, project, &node.task)?;
            let (id, _) = tasks::insert_node(db, project, &node.task)?;
            mapping.insert(node.id.clone(), id);
        }
    }
    let mut touched = BTreeSet::new();
    let mut removed = BTreeSet::new();
    for op in &proposal.operations {
        let target = match op {
            Operation::AddNode { node } => &node.id,
            Operation::RemoveNode { task_id }
            | Operation::AddEdge { task_id, .. }
            | Operation::RemoveEdge { task_id, .. } => task_id,
        };
        if removed.contains(target) {
            return Err(Rejection::MissingTask.into());
        }
        if let Some(task) = input.graph.tasks.get(target) {
            if task.status != Status::Pending {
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
    for id in touched {
        if next
            .node(id)
            .is_none_or(|n| n.dependencies.iter().ne(&input.graph.tasks[id].depends_on))
        {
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
