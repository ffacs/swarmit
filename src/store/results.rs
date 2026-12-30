//! Immutable results from a successful delivery. Never expose staging paths,
//! storage keys or artifact URIs through the administrator's result view.
use super::*;

#[derive(Debug, Serialize)]
pub struct TaskResult {
    pub task_id: String,
    pub delivery_id: String,
    #[serde(serialize_with = "graph::json_value")]
    pub outputs: Vec<u8>,
    pub attachments: Vec<Attachment>,
    pub integrated_revision: Option<String>,
    pub artifacts: Vec<PublishedArtifact>,
}

impl TaskResult {
    pub fn encode_json(&self) -> serde_json::Result<Vec<u8>> {
        crate::json::encode(self)
    }
}

#[derive(Debug, Serialize)]
pub struct PublishedArtifact {
    pub id: String,
    pub base_revision: Option<String>,
    pub result_revision: String,
    pub paths: Vec<String>,
}

impl Store {
    fn require_done(&self, call: Call<'_>, task: &str) -> Result<()> {
        call.authorize(Role::Admin)?;
        let status: Status = self
            .db
            .query_row(
                "SELECT status FROM tasks WHERE project_id=?1 AND task_id=?2",
                [call.project, task],
                |r| r.get(0),
            )
            .optional()?
            .ok_or(Rejection::MissingTask)?;
        if status != Status::Done {
            return Err(Rejection::TaskNotDone.into());
        }
        Ok(())
    }

    // A successful delivery is immutable, so a position remains valid
    // across pages. Stop reading as soon as the next file would not fit.
    pub(crate) fn task_attachments(
        &self,
        call: Call<'_>,
        task: &str,
        offset: u64,
        accept: impl FnMut(Attachment) -> bool,
    ) -> Result<bool> {
        self.require_done(call, task)?;
        let delivery: String = self.db.query_row(
            "SELECT delivery_id FROM deliveries WHERE project_id=?1 AND task_id=?2 AND status='DONE'",
            [call.project, task],
            |r| r.get(0),
        )?;
        attachments::published(&self.db, call.project, &delivery, offset, accept)
    }

    pub fn get_task_result(&self, call: Call<'_>, task: &str) -> Result<TaskResult> {
        let mut result = self.task_publication(call, task)?;
        attachments::published(&self.db, call.project, &result.delivery_id, 0, |file| {
            result.attachments.push(file);
            true
        })?;
        Ok(result)
    }

    // Web clients page attachments separately so a large manifest never
    // blocks inspection of outputs or artifact revisions.
    pub(crate) fn task_publication(&self, call: Call<'_>, task: &str) -> Result<TaskResult> {
        self.require_done(call, task)?;
        // DONE tasks have exactly one immutable success. Later publications
        // for the same artifact must not affect the version reported here.
        let (delivery_id, outputs, integrated_revision) = self.db.query_row(
            "SELECT d.delivery_id,d.outputs,i.snapshot_id FROM deliveries d
             LEFT JOIN integrated_deliveries i USING(project_id,delivery_id)
             WHERE d.project_id=?1 AND d.task_id=?2 AND d.status='DONE'",
            [call.project, task],
            |r| Ok((r.get::<_, String>(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let mut statement = self.db.prepare(
            "SELECT artifact_id,base_revision,result_revision,paths FROM artifact_publications
             WHERE project_id=?1 AND delivery_id=?2 ORDER BY artifact_id",
        )?;
        let mut rows = statement.query([call.project, &delivery_id])?;
        let mut artifacts = Vec::new();
        while let Some(row) = rows.next()? {
            artifacts.push(PublishedArtifact {
                id: row.get(0)?,
                base_revision: row.get(1)?,
                result_revision: row.get(2)?,
                paths: serde_json::from_slice(&row.get::<_, Vec<u8>>(3)?)?,
            });
        }
        Ok(TaskResult {
            task_id: task.into(),
            delivery_id,
            outputs,
            attachments: Vec::new(),
            integrated_revision,
            artifacts,
        })
    }
}
