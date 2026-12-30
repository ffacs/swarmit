use super::*;
use std::collections::BTreeMap;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectStatus {
    pub project_id: String,
    pub observed_at: i64,
    pub graph_version: u64,
    pub project_complete: bool,
    pub pending_decisions: Vec<Decision>,
    pub tasks: Vec<TaskStatus>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Decision {
    Task { task_id: String, needs_answer: bool },
}

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskStatus {
    pub task_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub node_version: u64,
    pub status: Status,
    pub depends_on: Vec<String>,
    pub unfinished: Vec<String>,
    pub replacements: BTreeMap<String, String>,
    pub needs_answer: bool,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub priority: i32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}

/// Administrator view of a single task. Use `encode_json` to embed its
/// original payload without converting numbers or changing whitespace.
#[derive(Debug, Serialize)]
pub struct TaskDetails {
    pub task_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub node_version: u64,
    pub status: Status,
    pub depends_on: Vec<String>,
    #[serde(serialize_with = "graph::json_value")]
    pub payload: Vec<u8>,
    pub scope: Vec<Grant>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub priority: i32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}

impl TaskDetails {
    pub fn encode_json(&self) -> serde_json::Result<Vec<u8>> {
        crate::json::encode(self)
    }

    pub(super) fn load(db: &Connection, project: &str, task: &str) -> Result<Self> {
        let (node_version, status, payload, scope, name, timeout_ms, priority, tags_raw) = db
            .prepare_cached(
                "SELECT t.node_version,t.status,t.payload,t.scope,n.name,o.timeout_ms,
                        COALESCE(s.priority,0),s.tags FROM tasks t
                 LEFT JOIN task_names n USING(project_id,task_id)
                 LEFT JOIN task_options o USING(project_id,task_id)
                 LEFT JOIN task_scheduling s USING(project_id,task_id)
                 WHERE t.project_id=?1 AND t.task_id=?2",
            )?
            .query_row([project, task], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get::<_, Vec<u8>>(3)?,
                    r.get(4)?,
                    r.get::<_, Option<i64>>(5)?.map(|ms| ms as u64),
                    r.get::<_, i64>(6)? as i32,
                    r.get::<_, Option<Vec<u8>>>(7)?,
                ))
            })
            .optional()?
            .ok_or(Rejection::MissingTask)?;
        let tags: Vec<String> = match tags_raw {
            Some(bytes) => serde_json::from_slice(&bytes)?,
            None => Vec::new(),
        };
        // As in project status, the target can be historical. Only exclude
        // retired prerequisites, including old edges left behind by a split.
        let depends_on = db
            .prepare_cached(
                "SELECT e.depends_on FROM dependencies e
                 JOIN tasks p ON p.project_id=e.project_id AND p.task_id=e.depends_on
                 WHERE e.project_id=?1 AND e.task_id=?2 AND p.status NOT IN ('DELETED','REPLACED')
                 ORDER BY e.depends_on",
            )?
            .query_map([project, task], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(TaskDetails {
            task_id: task.to_owned(),
            name,
            node_version,
            status,
            depends_on,
            payload,
            scope: serde_json::from_slice(&scope)?,
            timeout_ms,
            priority,
            tags,
        })
    }
}

/// Shared by live status and fresh empty-queue polls. A ready or blocked
/// PENDING task is unfinished, even when no active attempt exists.
pub(super) fn complete(db: &Connection, project: &str) -> Result<bool> {
    Ok(db
        .prepare_cached(
            "SELECT NOT EXISTS(SELECT 1 FROM maintenance_runs WHERE project_id=?1 AND result IS NULL)
         AND NOT EXISTS(SELECT 1 FROM tasks WHERE project_id=?1 AND status NOT IN ('DONE','DELETED','REPLACED'))",
        )?
        .query_row([project], |r| r.get(0))?)
}

impl Store {
    /// Like project_status, this live read never saves a replay receipt.
    pub fn get_task(&mut self, call: Call<'_>, task: &str) -> Result<TaskDetails> {
        call.authorize(Role::Admin)?;
        self.reclaim_due(call.project)?;
        let db = self.db.transaction()?;
        let details = TaskDetails::load(&db, call.project, task)?;
        db.commit()?;
        Ok(details)
    }

    /// GetProjectStatus is a live read. Its request ID is never a cache key.
    pub fn project_status(&mut self, call: Call<'_>) -> Result<ProjectStatus> {
        call.authorize(Role::Member)?;
        let observed_at = self.reclaim_due(call.project)?;
        let db = self.db.transaction()?;
        let status = snapshot(&db, call.project, observed_at, tasks(&db, call.project)?)?;
        db.commit()?;
        Ok(status)
    }
}

pub(super) fn snapshot(
    db: &Connection,
    project: &str,
    observed_at: i64,
    tasks: Vec<TaskStatus>,
) -> Result<ProjectStatus> {
    let graph_version = db
        .prepare_cached("SELECT graph_version FROM projects WHERE project_id=?1")?
        .query_row([project], |r| r.get(0))
        .optional()?
        .unwrap_or(0);
    let mut pending_decisions = Vec::new();
    for task in &tasks {
        if task.status == Status::Failed {
            pending_decisions.push(Decision::Task {
                task_id: task.task_id.clone(),
                needs_answer: task.needs_answer,
            });
        }
    }
    let project_complete = complete(db, project)?;
    Ok(ProjectStatus {
        project_id: project.to_owned(),
        observed_at,
        graph_version,
        project_complete,
        pending_decisions,
        tasks,
    })
}

fn col_str<'a>(row: &'a rusqlite::Row<'_>, col: usize) -> rusqlite::Result<&'a str> {
    row.get_ref(col)?.as_str().map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(col, rusqlite::types::Type::Text, Box::new(e))
    })
}

pub(super) fn tasks(db: &Connection, project: &str) -> Result<Vec<TaskStatus>> {
    selected_tasks(db, project, None)
}

/// Scan only active (`current_tasks` partial index) rows directly without a
/// `json_group_array` / `json_each` round-trip, temp sort, or empty
/// `replacements` scan.
pub(super) fn current_tasks(db: &Connection, project: &str) -> Result<Vec<TaskStatus>> {
    let mut rows = db.prepare_cached(
        "SELECT t.task_id,t.node_version,t.status,
            CASE WHEN t.status='FAILED' THEN COALESCE((
                SELECT a.help_request IS NOT NULL FROM attempts a
                WHERE a.project_id=t.project_id AND a.task_id=t.task_id ORDER BY a.node_version DESC LIMIT 1
            ),0) ELSE 0 END,
            n.name,COALESCE(s.priority,0),s.tags
         FROM tasks t
         LEFT JOIN task_names n USING(project_id,task_id)
         LEFT JOIN task_scheduling s USING(project_id,task_id)
         WHERE t.project_id=?1 AND t.status NOT IN ('DELETED','REPLACED')
         ORDER BY t.creation_order",
    )?;
    let mut tasks = rows
        .query_map([project], |r| {
            let tags_raw: Option<Vec<u8>> = r.get(6)?;
            let tags = tags_raw
                .and_then(|b| serde_json::from_slice(&b).ok())
                .unwrap_or_default();
            Ok(TaskStatus {
                task_id: r.get(0)?,
                node_version: r.get(1)?,
                status: r.get(2)?,
                needs_answer: r.get(3)?,
                name: r.get(4)?,
                priority: r.get::<_, i64>(5)? as i32,
                tags,
                depends_on: Vec::new(),
                unfinished: Vec::new(),
                replacements: BTreeMap::new(),
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if tasks.is_empty() {
        return Ok(tasks);
    }
    let index: HashMap<String, usize> = tasks
        .iter()
        .enumerate()
        .map(|(i, task)| (task.task_id.clone(), i))
        .collect();
    let mut edges = db.prepare_cached(
        "SELECT e.task_id,e.depends_on,p.status FROM dependencies e
         JOIN tasks c ON c.project_id=e.project_id AND c.task_id=e.task_id
         JOIN tasks p ON p.project_id=e.project_id AND p.task_id=e.depends_on
         WHERE e.project_id=?1
           AND c.status NOT IN ('DELETED','REPLACED')
           AND p.status NOT IN ('DELETED','REPLACED')
         ORDER BY e.task_id,e.depends_on",
    )?;
    let mut rows = edges.query([project])?;
    while let Some(r) = rows.next()? {
        let idx = index[col_str(r, 0)?];
        let task = &mut tasks[idx];
        let dep: String = r.get(1)?;
        if task.status == Status::Pending && r.get::<_, Status>(2)? != Status::Done {
            task.unfinished.push(dep.clone());
        }
        task.depends_on.push(dep);
    }
    Ok(tasks)
}

// Restrict all three indexed lookups to the same set. An unchanged poll
// never prepares or scans any of the task, edge or replacement queries.
pub(super) fn selected_tasks(
    db: &Connection,
    project: &str,
    ids: Option<&str>,
) -> Result<Vec<TaskStatus>> {
    if ids == Some("[]") {
        return Ok(Vec::new());
    }
    let query = |sql: &str, key: &str, order: &str| {
        let filter = if ids.is_some() {
            format!(" AND {key} IN (SELECT value FROM json_each(?2))")
        } else {
            String::new()
        };
        db.prepare_cached(&format!("{sql}{filter} {order}"))
    };
    let args = || rusqlite::params_from_iter(std::iter::once(project).chain(ids));
    let mut rows = query(
        "SELECT t.task_id,t.node_version,t.status,
            CASE WHEN t.status='FAILED' THEN COALESCE((
                SELECT a.help_request IS NOT NULL FROM attempts a
                WHERE a.project_id=t.project_id AND a.task_id=t.task_id ORDER BY a.node_version DESC LIMIT 1
            ),0) ELSE 0 END,
            n.name,COALESCE(s.priority,0),s.tags
         FROM tasks t
         LEFT JOIN task_names n USING(project_id,task_id)
         LEFT JOIN task_scheduling s USING(project_id,task_id)
         WHERE t.project_id=?1",
        "t.task_id",
        "ORDER BY t.creation_order",
    )?;
    let mut tasks = rows
        .query_map(args(), |r| {
            let tags_raw: Option<Vec<u8>> = r.get(6)?;
            let tags = tags_raw
                .and_then(|b| serde_json::from_slice(&b).ok())
                .unwrap_or_default();
            Ok(TaskStatus {
                task_id: r.get(0)?,
                node_version: r.get(1)?,
                status: r.get(2)?,
                needs_answer: r.get(3)?,
                name: r.get(4)?,
                priority: r.get::<_, i64>(5)? as i32,
                tags,
                depends_on: Vec::new(),
                unfinished: Vec::new(),
                replacements: BTreeMap::new(),
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if tasks.is_empty() {
        return Ok(tasks);
    }
    let index: HashMap<String, usize> = tasks
        .iter()
        .enumerate()
        .map(|(i, task)| (task.task_id.clone(), i))
        .collect();
    let mut edges = query(
        "SELECT e.task_id,e.depends_on,p.status FROM dependencies e
         JOIN tasks p ON p.project_id=e.project_id AND p.task_id=e.depends_on
         WHERE e.project_id=?1 AND p.status NOT IN ('DELETED','REPLACED')",
        "e.task_id",
        "ORDER BY e.task_id,e.depends_on",
    )?;
    let mut rows = edges.query(args())?;
    while let Some(r) = rows.next()? {
        let idx = index[col_str(r, 0)?];
        let task = &mut tasks[idx];
        let dep: String = r.get(1)?;
        if task.status == Status::Pending && r.get::<_, Status>(2)? != Status::Done {
            task.unfinished.push(dep.clone());
        }
        task.depends_on.push(dep);
    }
    let mut replacements = query(
        "SELECT parent_id,local_id,child_id FROM replacements WHERE project_id=?1",
        "parent_id",
        "",
    )?;
    let mut rows = replacements.query(args())?;
    while let Some(r) = rows.next()? {
        let idx = index[col_str(r, 0)?];
        tasks[idx].replacements.insert(r.get(1)?, r.get(2)?);
    }
    Ok(tasks)
}
