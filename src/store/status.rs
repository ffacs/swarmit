use super::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectStatus {
    pub project_id: String,
    pub observed_at: i64,
    pub graph_version: u64,
    pub project_complete: bool,
    pub pending_decisions: Vec<Decision>,
    pub requirements: Vec<RequirementStatus>,
    pub tasks: Vec<TaskStatus>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Decision {
    Conflict(Conflict),
    Planning {
        requirement_id: String,
        version: u64,
    },
    Task {
        task_id: String,
        needs_answer: bool,
    },
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequirementStatus {
    pub requirement_id: String,
    pub submitter: String,
    pub current: Revision,
    pub history: Vec<Revision>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision {
    pub version: u64,
    pub goal: String,
    pub author: String,
    pub created_at: i64,
    pub state: PlanningState,
    pub next_retry_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_id: Option<String>,
    /// IDs linked at planning time, including historical parents.
    pub task_ids: Vec<String>,
    /// Unique current descendants of the original plan after nested splits.
    pub active_task_ids: Vec<String>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskStatus {
    pub task_id: String,
    pub node_version: u64,
    pub status: Status,
    pub depends_on: Vec<String>,
    pub unfinished: Vec<String>,
    pub replacements: BTreeMap<String, String>,
    pub needs_answer: bool,
}

/// Shared by live status and fresh empty-queue polls. A ready or blocked
/// PENDING task is unfinished, even when no active attempt exists.
pub(super) fn complete(db: &Connection, project: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM current_requirements WHERE project_id=?1 AND state<>'PLANNED')
         AND NOT EXISTS(SELECT 1 FROM requirement_conflicts WHERE project_id=?1 AND superseded_at IS NULL)
         AND NOT EXISTS(SELECT 1 FROM maintenance_runs WHERE project_id=?1 AND result IS NULL)
         AND NOT EXISTS(SELECT 1 FROM tasks WHERE project_id=?1 AND status NOT IN ('DONE','DELETED','REPLACED'))",
        [project], |r|r.get(0),
    )?)
}

impl Store {
    /// GetProjectStatus is a live read. Its request ID is never a cache key.
    pub fn project_status(
        &mut self,
        call: Call<'_>,
        selected: Option<&str>,
    ) -> Result<ProjectStatus> {
        call.authorize(Role::Member)?;
        let observed_at = self.reclaim_due(call.project)?;
        let db = self.db.transaction()?;
        let graph_version = db
            .query_row(
                "SELECT graph_version FROM projects WHERE project_id=?1",
                [call.project],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);
        let (requirements, tasks) = records(
            &db,
            call.project,
            call.role == Role::Admin,
            History::Selected(selected),
        )?;
        let mut pending_decisions: Vec<_> = conflicts::pending(&db, call.project)?
            .into_iter()
            .map(Decision::Conflict)
            .collect();
        for requirement in &requirements {
            if requirement.current.state == PlanningState::PlanFailed {
                pending_decisions.push(Decision::Planning {
                    requirement_id: requirement.requirement_id.clone(),
                    version: requirement.current.version,
                });
            }
        }
        for task in &tasks {
            if task.status == Status::Failed {
                pending_decisions.push(Decision::Task {
                    task_id: task.task_id.clone(),
                    needs_answer: task.needs_answer,
                });
            }
        }
        let project_complete = complete(&db, call.project)?;
        db.commit()?;
        Ok(ProjectStatus {
            project_id: call.project.to_owned(),
            observed_at,
            graph_version,
            project_complete,
            pending_decisions,
            requirements,
            tasks,
        })
    }
}

fn active_ids(planned: &[String], by_id: &HashMap<&str, &TaskStatus>) -> Vec<String> {
    let mut pending: Vec<_> = planned.iter().map(String::as_str).collect();
    let mut active = BTreeSet::new();
    while let Some(id) = pending.pop() {
        let task = by_id[id];
        match task.status {
            Status::Replaced => pending.extend(task.replacements.values().map(String::as_str)),
            Status::Deleted => (),
            _ => {
                active.insert(id.to_owned());
            }
        }
    }
    active.into_iter().collect()
}

pub(super) enum History<'a> {
    All,
    Selected(Option<&'a str>),
}

pub(super) fn records(
    db: &Connection,
    project: &str,
    admin: bool,
    include: History<'_>,
) -> Result<(Vec<RequirementStatus>, Vec<TaskStatus>)> {
    let all = matches!(include, History::All);
    let selected = match include {
        History::All => None,
        History::Selected(id) => id,
    };
    let mut links = db.prepare_cached(
        "SELECT task_id FROM plan_tasks WHERE project_id=?1 AND requirement_id=?2 AND version=?3 ORDER BY task_id",
    )?;
    let mut query = db.prepare(
        "SELECT r.requirement_id,r.submitter,r.current_version,v.version,v.goal,v.author,v.created_at,
                v.state,v.next_retry_at,v.last_error,v.failure_id
         FROM requirements r JOIN requirement_versions v USING(project_id,requirement_id)
         WHERE r.project_id=?1 AND (v.version=r.current_version OR r.requirement_id=?2 OR ?3)
         ORDER BY r.creation_order,v.version",
    )?;
    let mut rows = query.query(params![project, selected, all])?;
    let mut result = Vec::new();
    let mut history = Vec::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let version: u64 = row.get(3)?;
        let current = version == row.get::<_, u64>(2)?;
        let revision = Revision {
            active_task_ids: Vec::new(),
            version,
            goal: row.get(4)?,
            author: row.get(5)?,
            created_at: row.get(6)?,
            state: row.get(7)?,
            next_retry_at: if current { row.get(8)? } else { None },
            last_error: if admin { row.get(9)? } else { None },
            failure_id: if current && admin { row.get(10)? } else { None },
            task_ids: links
                .query_map(params![project, id, version], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?,
        };
        if all || selected == Some(id.as_str()) {
            history.push(revision.clone());
        }
        if current {
            result.push(RequirementStatus {
                requirement_id: id,
                submitter: row.get(1)?,
                current: revision,
                history: std::mem::take(&mut history),
            });
        }
    }
    if selected.is_some_and(|id| !result.iter().any(|r| r.requirement_id == id)) {
        return Err(Rejection::MissingRequirement.into());
    }
    let tasks = tasks(db, project)?;
    let by_id: HashMap<_, _> = tasks.iter().map(|t| (t.task_id.as_str(), t)).collect();
    for requirement in &mut result {
        for revision in requirement
            .history
            .iter_mut()
            .chain([&mut requirement.current])
        {
            revision.active_task_ids = active_ids(&revision.task_ids, &by_id);
        }
    }
    Ok((result, tasks))
}

fn tasks(db: &Connection, project: &str) -> Result<Vec<TaskStatus>> {
    let mut rows = db.prepare(
        "SELECT t.task_id,t.node_version,t.status,t.status='FAILED' AND COALESCE((
            SELECT a.help_request IS NOT NULL FROM attempts a
            WHERE a.project_id=t.project_id AND a.task_id=t.task_id ORDER BY a.node_version DESC LIMIT 1
         ),0) FROM tasks t
         WHERE t.project_id=?1 ORDER BY t.creation_order",
    )?;
    let mut tasks = rows
        .query_map([project], |r| {
            Ok(TaskStatus {
                task_id: r.get(0)?,
                node_version: r.get(1)?,
                status: r.get(2)?,
                needs_answer: r.get(3)?,
                depends_on: Vec::new(),
                unfinished: Vec::new(),
                replacements: BTreeMap::new(),
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut index: HashMap<_, _> = tasks
        .iter_mut()
        .map(|task| (task.task_id.clone(), task))
        .collect();
    let mut edges = db.prepare(
        "SELECT e.task_id,e.depends_on,p.status FROM dependencies e
         JOIN tasks p ON p.project_id=e.project_id AND p.task_id=e.depends_on
         WHERE e.project_id=?1 AND p.status NOT IN ('DELETED','REPLACED') ORDER BY e.task_id,e.depends_on",
    )?;
    let mut rows = edges.query([project])?;
    while let Some(r) = rows.next()? {
        let task = index
            .get_mut(&r.get::<_, String>(0)?)
            .expect("edge target exists");
        let dep: String = r.get(1)?;
        if task.status == Status::Pending && r.get::<_, Status>(2)? != Status::Done {
            task.unfinished.push(dep.clone());
        }
        task.depends_on.push(dep);
    }
    let mut replacements =
        db.prepare("SELECT parent_id,local_id,child_id FROM replacements WHERE project_id=?1")?;
    let mut rows = replacements.query([project])?;
    while let Some(r) = rows.next()? {
        let task = index
            .get_mut(&r.get::<_, String>(0)?)
            .expect("replacement parent exists");
        task.replacements.insert(r.get(1)?, r.get(2)?);
    }
    drop(index);
    Ok(tasks)
}
