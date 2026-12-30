//! A cursor is valid for one project on one running writer. Each browser
//! can resume independently. A new writer sends a fresh baseline.
use std::time::{Duration, Instant};
use tokio::sync::watch;

use super::*;

#[derive(Debug, Serialize)]
pub struct Dashboard {
    pub cursor: String,
    pub delta: bool,
    pub current_only: bool,
    #[serde(flatten)]
    pub status: ProjectStatus,
}

#[derive(Debug, Clone, Default)]
pub struct StatusWait {
    pub since_cursor: Option<String>,
    pub since_graph_version: Option<u64>,
    pub task_ids: Vec<String>,
    pub until_complete: bool,
    pub current_only: bool,
}

pub(crate) enum StatusWaitCheck {
    Ready(Dashboard),
    TimedOut(Dashboard),
    Pending {
        changes: watch::Receiver<u64>,
        expiry: Option<Instant>,
    },
}

fn cursor_matches(since: &str, epoch: &str, current_only: bool, revision: u64) -> bool {
    let Some(rest) = since.strip_prefix(epoch) else {
        return false;
    };
    let mid = if current_only { ".true." } else { ".false." };
    let Some(rev) = rest.strip_prefix(mid) else {
        return false;
    };
    rev.parse::<u64>().ok() == Some(revision) && rev == revision.to_string()
}

impl Store {
    pub(crate) fn status_wait_check(
        &mut self,
        call: Call<'_>,
        wait: &StatusWait,
        materialize_if_pending: bool,
    ) -> Result<StatusWaitCheck> {
        call.authorize(Role::Member)?;
        let project = call.project;
        let start = Instant::now();
        let now = self.reclaim_due(project)?;
        let any_explicit = wait.since_cursor.is_some()
            || wait.since_graph_version.is_some()
            || !wait.task_ids.is_empty()
            || wait.until_complete;
        let wait_complete = wait.until_complete || !any_explicit;

        let mut ready = false;
        if let Some(since) = wait.since_cursor.as_deref() {
            let current: Option<(String, u64)> = self
                .db
                .prepare_cached(
                    "SELECT epoch,revision FROM dashboard_projects WHERE project_id=?1",
                )?
                .query_row([project], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?;
            let unchanged = current.as_ref().is_some_and(|(epoch, revision)| {
                cursor_matches(since, epoch, wait.current_only, *revision)
            });
            if !unchanged {
                ready = true;
            }
        }
        if !ready && let Some(since_ver) = wait.since_graph_version {
            let version: u64 = self
                .db
                .prepare_cached("SELECT graph_version FROM projects WHERE project_id=?1")?
                .query_row([project], |r| r.get(0))
                .optional()?
                .unwrap_or(0);
            if version > since_ver {
                ready = true;
            }
        }
        if !ready && wait_complete {
            let has_failed: bool = self
                .db
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM tasks WHERE project_id=?1 AND status='FAILED')",
                )?
                .query_row([project], |r| r.get(0))?;
            if has_failed || status::complete(&self.db, project)? {
                ready = true;
            }
        }
        if !ready && !wait.task_ids.is_empty() {
            let mut all_settled = true;
            if let Some(schedule) = self.schedules.get(project) {
                for id in &wait.task_ids {
                    match schedule.node(id).map(|node| node.status) {
                        Some(Status::Failed) => {
                            ready = true;
                            break;
                        }
                        Some(Status::Pending | Status::Running) => {
                            all_settled = false;
                        }
                        _ => (),
                    }
                }
            }
            if all_settled {
                ready = true;
            }
        }
        if ready {
            let dash = self.dashboard_after_reclaim(
                project,
                now,
                wait.since_cursor.as_deref(),
                wait.current_only,
            )?;
            return Ok(StatusWaitCheck::Ready(dash));
        }
        if materialize_if_pending {
            let dash = self.dashboard_after_reclaim(
                project,
                now,
                wait.since_cursor.as_deref(),
                wait.current_only,
            )?;
            return Ok(StatusWaitCheck::TimedOut(dash));
        }
        let expires_at: Option<i64> = self
            .db
            .prepare_cached(
                "SELECT min(expires_at) FROM attempts WHERE project_id=?1 AND ended_at IS NULL",
            )?
            .query_row([project], |r| r.get(0))?;
        let expiry = expires_at.and_then(|end| {
            let delta = u64::try_from(end.saturating_sub(now)).unwrap_or(0);
            start.checked_add(Duration::from_millis(delta))
        });
        let changes = self.subscribe_status(project);
        Ok(StatusWaitCheck::Pending { changes, expiry })
    }

    pub(crate) fn dashboard(
        &mut self,
        call: Call<'_>,
        since: Option<&str>,
        current_only: bool,
    ) -> Result<Dashboard> {
        call.authorize(Role::Member)?;
        let project = call.project;
        let observed_at = self.reclaim_due(project)?;
        self.dashboard_after_reclaim(project, observed_at, since, current_only)
    }

    fn dashboard_after_reclaim(
        &mut self,
        project: &str,
        observed_at: i64,
        since: Option<&str>,
        current_only: bool,
    ) -> Result<Dashboard> {
        let db = self.db.transaction()?;
        let (epoch, revision): (String, u64) = match db
            .query_row(
                "SELECT epoch,revision FROM dashboard_projects WHERE project_id=?1",
                [project],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
        {
            Some(position) => position,
            None => {
                let epoch = uuid::Uuid::new_v4().to_string();
                db.execute(
                    "INSERT INTO dashboard_projects(project_id,epoch) VALUES (?1,?2)",
                    [project, &epoch],
                )?;
                (epoch, 0)
            }
        };
        let prefix = format!("{epoch}.{current_only}.");
        let start = since
            .and_then(|s| s.strip_prefix(&prefix))
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|v| *v <= revision);
        let tasks = match start {
            None if current_only => {
                let ids: String = db.query_row(
                    "SELECT json_group_array(task_id) FROM tasks
                     WHERE project_id=?1 AND status NOT IN ('DELETED','REPLACED')",
                    [project],
                    |r| r.get(0),
                )?;
                status::selected_tasks(&db, project, Some(&ids))?
            }
            None => status::tasks(&db, project)?,
            Some(v) if v == revision => Vec::new(),
            Some(v) => {
                // Finishing a parent changes its children's unfinished list
                // without bumping their versions. Retirement also removes
                // historical prerequisites from the public projection.
                let ids: String = db.query_row(
                    "WITH changed AS (
                       SELECT task_id FROM dashboard_changes WHERE project_id=?1 AND revision>?2
                     )
                     SELECT json_group_array(task_id) FROM (
                       SELECT task_id FROM changed
                       UNION SELECT e.task_id FROM changed c
                       CROSS JOIN tasks t CROSS JOIN dependencies e
                       WHERE t.project_id=?1 AND t.task_id=c.task_id
                       AND t.status IN ('DONE','DELETED','REPLACED')
                       AND e.project_id=?1 AND e.depends_on=t.task_id
                     )",
                    params![project, v],
                    |r| r.get(0),
                )?;
                status::selected_tasks(&db, project, Some(&ids))?
            }
        };
        let status = status::snapshot(&db, project, observed_at, tasks)?;
        db.commit()?;
        Ok(Dashboard {
            cursor: format!("{prefix}{revision}"),
            delta: start.is_some(),
            current_only,
            status,
        })
    }
}

#[derive(Serialize)]
pub(crate) struct HistoryPage {
    graph_version: u64,
    page: u32,
    page_size: u32,
    total: u64,
    tasks: Vec<TaskStatus>,
}

impl Store {
    pub(crate) fn project_history(
        &mut self,
        call: Call<'_>,
        page: u32,
        page_size: u32,
        query: &str,
    ) -> Result<HistoryPage> {
        call.authorize(Role::Member)?;
        let project = call.project;
        let db = self.db.transaction()?;
        let version = db
            .query_row(
                "SELECT graph_version FROM projects WHERE project_id=?1",
                [project],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);
        // Treat search text literally, including percent and underscore.
        let filter = "FROM tasks t WHERE t.project_id=?1 AND t.status IN ('DELETED','REPLACED')
            AND (?2='' OR instr(lower(t.task_id),lower(?2))>0 OR EXISTS(
              SELECT 1 FROM task_names n WHERE n.project_id=t.project_id AND n.task_id=t.task_id
              AND instr(lower(n.name),lower(?2))>0))";
        let total: u64 = db.query_row(
            &format!("SELECT count(*) {filter}"),
            [project, query],
            |r| r.get(0),
        )?;
        let offset = u64::from(page) * u64::from(page_size);
        let ids: String = db.query_row(
            &format!(
                "SELECT json_group_array(task_id) FROM (
                SELECT t.task_id {filter} ORDER BY t.creation_order DESC LIMIT ?3 OFFSET ?4)"
            ),
            params![project, query, page_size, offset],
            |r| r.get(0),
        )?;
        let mut tasks = status::selected_tasks(&db, project, Some(&ids))?;
        tasks.reverse();
        db.commit()?;
        Ok(HistoryPage {
            graph_version: version,
            page,
            page_size,
            total,
            tasks,
        })
    }
}
