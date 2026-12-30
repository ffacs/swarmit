//! Aggregate only public timing and count data. A queue interval begins
//! when an attempt can actually be dispatched, including after a retry.
use super::*;

#[derive(Debug, Serialize)]
pub struct ProjectMetrics {
    pub project_id: String,
    pub observed_at: i64,
    pub attempts: u64,
    pub finished_attempts: u64,
    pub failed_attempts: u64,
    pub expired_attempts: u64,
    pub retry_attempts: u64,
    pub queue_samples: u64,
    pub mean_queue_ms: Option<f64>,
    pub execution_samples: u64,
    pub mean_execution_ms: Option<f64>,
    pub failure_rate: Option<f64>,
    pub retry_rate: Option<f64>,
}

pub(super) fn added(
    db: &Connection,
    project: &str,
    graph: Option<&Schedule>,
    id: &str,
    dependencies: &[String],
) -> Result<()> {
    if dependencies.iter().all(|dep| {
        graph
            .and_then(|g| g.node(dep))
            .is_some_and(|n| n.status == Status::Done)
    }) {
        enqueue(db, project, id)?;
    }
    Ok(())
}

pub(super) fn enqueue(db: &Connection, project: &str, task: &str) -> Result<()> {
    // The writer observes its clock before every mutation, including
    // maintenance, startup expiry and a claim that immediately retries.
    db.prepare_cached(
        "INSERT INTO queue_entries(project_id,task_id,queued_at)
         SELECT ?1,?2,observed_at FROM master_clock WHERE singleton=1",
    )?
    .execute([project, task])?;
    Ok(())
}

pub(super) fn dequeue(db: &Connection, project: &str, task: &str) -> Result<()> {
    db.prepare_cached(
        "DELETE FROM queue_entries WHERE project_id=?1 AND task_id=?2 AND lease_id IS NULL",
    )?
    .execute([project, task])?;
    Ok(())
}

impl Store {
    pub fn project_metrics(&mut self, call: Call<'_>) -> Result<ProjectMetrics> {
        call.authorize(Role::Member)?;
        let observed_at = self.reclaim_due(call.project)?;
        let mut statement = self.db.prepare_cached(
            "SELECT count(*), count(a.ended_at),
                    count(*) FILTER (WHERE a.outcome IN ('FAILURE','EXPIRED')),
                    count(*) FILTER (WHERE a.outcome='EXPIRED'),
                    count(*) FILTER (WHERE a.attempt_no>1),
                    count(d.started_at-q.queued_at), avg(d.started_at-q.queued_at),
                    count(a.ended_at-d.started_at), avg(a.ended_at-d.started_at)
             FROM attempts a
             LEFT JOIN attempt_details d USING(project_id,lease_id)
             LEFT JOIN queue_entries q USING(project_id,lease_id)
             WHERE a.project_id=?1",
        )?;
        Ok(statement.query_row([call.project], |r| {
            let attempts: u64 = r.get(0)?;
            let finished_attempts: u64 = r.get(1)?;
            let failed_attempts: u64 = r.get(2)?;
            let retry_attempts: u64 = r.get(4)?;
            Ok(ProjectMetrics {
                project_id: call.project.into(),
                observed_at,
                attempts,
                finished_attempts,
                failed_attempts,
                expired_attempts: r.get(3)?,
                retry_attempts,
                queue_samples: r.get(5)?,
                mean_queue_ms: r.get(6)?,
                execution_samples: r.get(7)?,
                mean_execution_ms: r.get(8)?,
                failure_rate: (finished_attempts != 0)
                    .then(|| failed_attempts as f64 / finished_attempts as f64),
                retry_rate: (attempts != 0).then(|| retry_attempts as f64 / attempts as f64),
            })
        })?)
    }
}
