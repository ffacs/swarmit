//! A cursor is valid for one project on one running writer. Each browser
//! can resume independently. A new writer sends a fresh baseline.
use super::*;

#[derive(Serialize)]
pub(crate) struct Dashboard {
    cursor: String,
    delta: bool,
    current_only: bool,
    #[serde(flatten)]
    status: ProjectStatus,
}

impl Store {
    pub(crate) fn dashboard(
        &mut self,
        call: Call<'_>,
        since: Option<&str>,
        current_only: bool,
    ) -> Result<Dashboard> {
        call.authorize(Role::Member)?;
        let project = call.project;
        let observed_at = self.reclaim_due(project)?;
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
        query: &str,
    ) -> Result<HistoryPage> {
        const SIZE: u32 = 50;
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
        let offset = u64::from(page) * u64::from(SIZE);
        let ids: String = db.query_row(
            &format!(
                "SELECT json_group_array(task_id) FROM (
                SELECT t.task_id {filter} ORDER BY t.creation_order DESC LIMIT ?3 OFFSET ?4)"
            ),
            params![project, query, SIZE, offset],
            |r| r.get(0),
        )?;
        let mut tasks = status::selected_tasks(&db, project, Some(&ids))?;
        tasks.reverse();
        db.commit()?;
        Ok(HistoryPage {
            graph_version: version,
            page,
            page_size: SIZE,
            total,
            tasks,
        })
    }
}
