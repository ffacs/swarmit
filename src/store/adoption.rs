//! Planner context and atomic adoption. The Planner names the records it used.
//! The writer, not the agent, owns the versions behind those names.
use std::collections::{BTreeMap, BTreeSet};

use super::*;

#[derive(Debug, Serialize, Default)]
pub struct GraphView {
    pub graph_version: u64,
    pub tasks: BTreeMap<String, TaskView>,
    pub artifacts: BTreeMap<String, ArtifactView>,
}

/// Task data is stored as bytes. For the agent protocol build a
/// [`crate::agent::AgentRequest`] and call its `encode` method.
#[derive(Debug, Serialize)]
pub struct TaskView {
    pub node_version: u64,
    pub status: Status,
    #[serde(serialize_with = "json_value")]
    pub payload: Vec<u8>,
    pub scope: Vec<Grant>,
    pub depends_on: Vec<String>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "json_result"
    )]
    pub outputs: Option<Vec<u8>>,
}

// The graph is an agent view. Internal receipts continue to fingerprint
// the original bytes, including any surrounding whitespace.
fn json_value<S: serde::Serializer>(
    bytes: &[u8],
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_bytes(bytes)
}

fn json_result<S: serde::Serializer>(
    value: &Option<Vec<u8>>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match value {
        Some(bytes) => json_value(bytes, serializer),
        None => serializer.serialize_none(),
    }
}

#[derive(Debug, Serialize)]
pub struct ArtifactView {
    pub kind: ArtifactKind,
    pub revision: Option<String>,
    pub uri: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    /// An explicit empty list means no new work. The Planner can still link
    /// reused tasks, or leave the version with no work and no plan links.
    pub tasks: Vec<ProposedTask>,
    #[serde(default)]
    pub reuse: Vec<String>,
    /// Other tasks considered when deciding what work is needed.
    #[serde(default)]
    pub relied_on: Vec<String>,
    #[serde(default)]
    pub artifacts: Vec<String>,
}

impl GraphView {
    pub(super) fn capture(db: &Connection, project: &str) -> Result<Self> {
        let graph_version = db.query_row(
            "SELECT graph_version FROM projects WHERE project_id=?1",
            [project],
            |r| r.get(0),
        )?;
        let mut tasks = BTreeMap::new();
        let mut stmt=db.prepare(
            "SELECT t.task_id,t.node_version,t.status,t.payload,t.scope,d.outputs
             FROM tasks t LEFT JOIN deliveries d ON d.project_id=t.project_id AND d.task_id=t.task_id
             AND d.status='DONE' WHERE t.project_id=?1 AND t.status NOT IN ('DELETED','REPLACED')"
        )?;
        let mut rows = stmt.query([project])?;
        while let Some(r) = rows.next()? {
            tasks.insert(
                r.get::<_, String>(0)?,
                TaskView {
                    node_version: r.get(1)?,
                    status: r.get(2)?,
                    payload: r.get(3)?,
                    scope: serde_json::from_slice(&r.get::<_, Vec<u8>>(4)?)?,
                    depends_on: Vec::new(),
                    outputs: r.get(5)?,
                },
            );
        }
        let mut stmt=db.prepare(
            "SELECT task_id,depends_on FROM current_edges WHERE project_id=?1 ORDER BY task_id,depends_on"
        )?;
        let mut rows = stmt.query([project])?;
        while let Some(r) = rows.next()? {
            let id: String = r.get(0)?;
            tasks
                .get_mut(&id)
                .expect("active target")
                .depends_on
                .push(r.get(1)?);
        }
        let artifacts = db
            .prepare(
                "SELECT artifact_id,revision,uri,kind FROM current_artifacts WHERE project_id=?1",
            )?
            .query_map([project], |r| {
                Ok((
                    r.get(0)?,
                    ArtifactView {
                        kind: r.get(3)?,
                        revision: r.get(1)?,
                        uri: r.get(2)?,
                    },
                ))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Self {
            graph_version,
            tasks,
            artifacts,
        })
    }

    pub(super) fn check(
        &self,
        db: &Connection,
        project: &str,
        nodes: &BTreeSet<&str>,
        artifacts: &BTreeSet<&str>,
    ) -> Result<()> {
        // Invalid references consume the validation budget, even if another
        // (valid) input became stale. Classification must not depend on ID order.
        for &id in nodes {
            if !self.tasks.contains_key(id) {
                return Err(Rejection::MissingPrerequisite(id.to_owned()).into());
            }
        }
        if artifacts.iter().any(|id| !self.artifacts.contains_key(*id)) {
            return Err(Rejection::InvalidScope.into());
        }
        let mut lookup = db.prepare_cached(
            "SELECT node_version FROM tasks WHERE project_id=?1 AND task_id=?2
             AND status NOT IN ('DELETED','REPLACED')",
        )?;
        for &id in nodes {
            let expected = &self.tasks[id];
            if lookup
                .query_row([project, id], |r| r.get::<_, u64>(0))
                .optional()?
                != Some(expected.node_version)
            {
                return Err(Rejection::StaleNode.into());
            }
        }
        let mut lookup = db.prepare_cached(
            "SELECT revision FROM artifacts WHERE project_id=?1 AND artifact_id=?2",
        )?;
        for &id in artifacts {
            let expected = &self.artifacts[id];
            // No artifact, an unpublished artifact and a published revision are distinct.
            let revision = lookup
                .query_row([project, id], |r| r.get::<_, Option<String>>(0))
                .optional()?;
            if revision.as_ref() != Some(&expected.revision) {
                return Err(Rejection::StaleArtifact.into());
            }
        }
        Ok(())
    }
}

struct Batch {
    mapping: BTreeMap<String, String>,
    local: Schedule,
    incoming: Vec<Dependency>,
}

impl Store {
    pub fn adopt_plan(&mut self, job: &PlanningJob, plan: &Plan) -> Result<PlanningResult> {
        let mut tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let input = job.input();
        let saved = tx.query_row(
            "SELECT mapping FROM adopted_plans WHERE project_id=?1 AND requirement_id=?2 AND version=?3",
            params![input.project_id,input.requirement_id,input.version],|r|r.get::<_,Vec<u8>>(0),
        ).optional()?;
        if let Some(saved) = saved {
            return Ok(PlanningResult::Planned {
                mapping: serde_json::from_slice(&saved)?,
            });
        }
        if !job.current(&tx)? {
            return Ok(PlanningResult::Superseded);
        }
        let now = observe_time(&tx, (self.clock)())?;
        let mut sp = tx.savepoint()?;
        match stage_plan(&sp, job, plan, now) {
            Ok(batch) => {
                sp.commit()?;
                tx.commit()?;
                self.observed_at = now;
                self.schedules
                    .get_mut(&input.project_id)
                    .expect("requirement project")
                    .apply_plan(batch.local, batch.incoming);
                Ok(PlanningResult::Planned {
                    mapping: batch.mapping,
                })
            }
            Err(Error::Rejected(error)) => {
                sp.rollback()?;
                sp.commit()?;
                let reason = match error {
                    Rejection::StaleNode | Rejection::StaleArtifact => {
                        PlanFailure::Conflict(error.to_string())
                    }
                    other => PlanFailure::Execution(other.to_string()),
                };
                let outcome = planning::record_failure(&tx, job, reason, now)?;
                tx.commit()?;
                self.observed_at = now;
                Ok(outcome)
            }
            Err(error) => Err(error),
        }
    }
}

fn stage_plan(db: &Connection, job: &PlanningJob, plan: &Plan, now: i64) -> Result<Batch> {
    let v = job.input();
    let project = &v.project_id;
    let mut local_ids = BTreeSet::new();
    for task in &plan.tasks {
        if task.id.trim().is_empty()
            || v.graph.tasks.contains_key(&task.id)
            || !local_ids.insert(task.id.as_str())
        {
            return Err(Rejection::InvalidLocalId(task.id.clone()).into());
        }
    }
    let mut reuse: BTreeSet<&str> = plan.reuse.iter().map(String::as_str).collect();
    let mut artifacts: BTreeSet<&str> = plan.artifacts.iter().map(String::as_str).collect();
    for proposed in &plan.tasks {
        reuse.extend(
            proposed
                .task
                .depends_on
                .iter()
                .map(String::as_str)
                .filter(|id| !local_ids.contains(id)),
        );
        artifacts.extend(proposed.task.scope.iter().map(|g| g.id.as_str()));
    }
    let mut relied_on = reuse.clone();
    relied_on.extend(plan.relied_on.iter().map(String::as_str));
    v.graph.check(db, project, &relied_on, &artifacts)?;

    let mut mapping = BTreeMap::new();
    let mut nodes = Vec::new();
    for proposal in &plan.tasks {
        tasks::validate(db, project, &proposal.task)?;
        let (id, creation_order) = tasks::insert_node(db, project, &proposal.task)?;
        nodes.push(Task {
            id: id.clone(),
            creation_order,
            status: Status::Pending,
        });
        mapping.insert(proposal.id.clone(), id);
    }
    let mut internal = Vec::new();
    let mut incoming = Vec::new();
    for item in &plan.tasks {
        let target = &mapping[&item.id];
        for dep in &item.task.depends_on {
            if dep == &item.id {
                return Err(Rejection::Cycle.into());
            }
            let (source, edges) = match mapping.get(dep) {
                Some(id) => (id, &mut internal),
                None => (dep, &mut incoming),
            };
            tasks::connect(db, project, source, target)?;
            edges.push(Dependency {
                task_id: target.clone(),
                depends_on: source.clone(),
            });
        }
    }
    // No new edge targets an existing task. A cycle must be local to this batch.
    let local = match Schedule::rebuild(nodes, internal) {
        Err(ScheduleError::Cycle) => return Err(Rejection::Cycle.into()),
        other => other?,
    };
    for id in mapping.values().map(String::as_str).chain(reuse) {
        db.execute("INSERT INTO plan_tasks(project_id,requirement_id,version,task_id) VALUES (?1,?2,?3,?4)",
            params![project,v.requirement_id,v.version,id])?;
    }
    if !mapping.is_empty() {
        tasks::bump_graph(db, project)?;
    }
    db.execute(
        "INSERT INTO adopted_plans(project_id,requirement_id,version,invocation_id,adopted_at,mapping)
         VALUES (?1,?2,?3,?4,?5,?6)",
        params![project,v.requirement_id,v.version,job.invocation_id,now,serde_json::to_vec(&mapping)?],
    )?;
    db.execute(
        "UPDATE requirement_versions SET state='PLANNED', invocation_id=NULL, conflicts=0,
         failure_id=NULL, last_error=NULL, next_retry_at=NULL
         WHERE project_id=?1 AND requirement_id=?2 AND version=?3",
        params![project, v.requirement_id, v.version],
    )?;
    Ok(Batch {
        mapping,
        local,
        incoming,
    })
}
