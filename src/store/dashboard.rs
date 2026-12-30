//! A cursor is valid for one project on one running writer. Each browser
//! can resume independently. A new writer sends a fresh baseline.
use super::*;

#[derive(Serialize)]
pub(crate) struct Dashboard {
    cursor: String,
    delta: bool,
    #[serde(flatten)]
    status: ProjectStatus,
}

impl Store {
    pub(crate) fn dashboard(&mut self, call: Call<'_>, since: Option<&str>) -> Result<Dashboard> {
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
        let start = since
            .and_then(|s| s.split_once('.'))
            .filter(|(key, _)| *key == epoch)
            .and_then(|(_, value)| value.parse::<u64>().ok())
            .filter(|v| *v <= revision);
        let tasks = match start {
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
            cursor: format!("{epoch}.{revision}"),
            delta: start.is_some(),
            status,
        })
    }
}
