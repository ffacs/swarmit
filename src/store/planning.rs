//! Durable scheduling for stateless Planner invocations. The writer returns a
//! ticket before starting a process. A late reply cannot finish a later run.
use super::*;
use std::time::Duration;
use tokio::sync::watch;

const BUDGET: u32 = 3;

#[derive(Debug)]
pub struct PlanningJob {
    pub(super) invocation_id: String,
    pub(super) input: PlanningInput,
}

#[derive(Debug, Serialize)]
pub struct PlanningInput {
    pub project_id: String,
    pub requirement_id: String,
    pub version: u64,
    pub goal: String,
    pub previous_goal: Option<String>,
    pub last_error: Option<String>,
    pub failures: u32,
    pub conflicts: u32,
    pub graph: GraphView,
}

impl PlanningJob {
    pub fn input(&self) -> &PlanningInput {
        &self.input
    }

    pub(super) fn current(&self, db: &Connection) -> Result<bool> {
        let input = self.input();
        Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM current_requirements WHERE project_id=?1 AND requirement_id=?2
             AND version=?3 AND state='PLANNING' AND invocation_id=?4)",
            params![input.project_id, input.requirement_id, input.version, self.invocation_id],
            |r| r.get(0),
        )?)
    }
}

#[derive(Debug)]
pub enum PlanFailure {
    Execution(String),
    Conflict(String),
}

#[derive(Debug, PartialEq, Eq)]
pub enum PlanningResult {
    Planned {
        mapping: std::collections::BTreeMap<String, String>,
    },
    RetryAt(i64),
    Failed {
        failure_id: String,
    },
    Superseded,
}

impl Store {
    // Register before the startup scan. Notifications are only hints to
    // re-read the durable queue and can safely coalesce across rapid edits.
    pub(crate) fn planning_events(&mut self, project: &str) -> Result<watch::Receiver<()>> {
        let channel = self
            .planning_events
            .entry(project.into())
            .or_insert_with(|| watch::channel(()).0);
        // The driver and each draining job own receivers. Serialize the
        // subscription check with reservations, even across restarts.
        if channel.receiver_count() != 0 {
            return Err(Error::PlannerActive);
        }
        Ok(channel.subscribe())
    }

    pub(super) fn planning_notification(
        &self,
        project: &str,
    ) -> impl FnOnce(&mut Schedule) + use<> {
        let channel = self.planning_events.get(project).cloned();
        move |_| {
            if let Some(channel) = channel {
                channel.send_replace(());
            }
        }
    }

    pub(crate) fn planning_wait(&self, project: &str) -> Result<Option<Duration>> {
        let due: Option<i64> = self.db.query_row(
            "SELECT min(COALESCE(next_retry_at,0)) FROM current_requirements
             WHERE project_id=?1 AND state='PENDING_PLAN'",
            [project],
            |row| row.get(0),
        )?;
        let now = (self.clock)().max(self.observed_at);
        Ok(due.map(|at| Duration::from_millis(at.saturating_sub(now).clamp(1, 2000) as u64)))
    }

    pub(crate) fn planning_current(&self, job: &PlanningJob) -> Result<bool> {
        job.current(&self.db)
    }

    /// A graceful stop, like an interrupted process at restart, does not
    /// spend an execution attempt. Only the original reservation can reopen.
    pub(crate) fn interrupt_planning(&mut self, job: &PlanningJob) -> Result<()> {
        let input = job.input();
        self.db.execute(
            "UPDATE requirement_versions SET state='PENDING_PLAN',invocation_id=NULL
             WHERE project_id=?1 AND requirement_id=?2 AND version=?3
             AND state='PLANNING' AND invocation_id=?4 AND EXISTS (
                 SELECT 1 FROM requirements WHERE project_id=?1 AND requirement_id=?2 AND current_version=?3
             )",
            params![
                input.project_id,
                input.requirement_id,
                input.version,
                job.invocation_id
            ],
        )?;
        Ok(())
    }

    /// Reserve one due version. Returning None never starts maintenance.
    pub fn start_planning(&mut self, project: &str) -> Result<Option<PlanningJob>> {
        let tx = self.db.transaction()?;
        let now = (self.clock)().max(self.observed_at);
        let input = tx.query_row(
            "SELECT v.requirement_id, v.version, v.goal, prev.goal, v.last_error, v.failures, v.conflicts
             FROM current_requirements v LEFT JOIN requirement_versions prev
             ON prev.project_id=v.project_id AND prev.requirement_id=v.requirement_id AND prev.version=v.version-1
             WHERE v.project_id=?1 AND v.state='PENDING_PLAN' AND (v.next_retry_at IS NULL OR v.next_retry_at<=?2)
             ORDER BY COALESCE(v.next_retry_at,v.created_at), v.creation_order LIMIT 1",
            params![project,now],
            |r| Ok(PlanningInput {
                project_id:project.to_owned(),requirement_id:r.get(0)?,version:r.get(1)?,graph:GraphView::default(),
                goal:r.get(2)?,previous_goal:r.get(3)?,last_error:r.get(4)?,failures:r.get(5)?,conflicts:r.get(6)?,
            }),
        ).optional()?;
        let Some(mut input) = input else {
            return Ok(None);
        };
        input.graph = GraphView::capture(&tx, project)?;
        let invocation_id = uuid::Uuid::new_v4().to_string();
        let now = observe_time(&tx, now)?;
        tx.execute(
            "UPDATE requirement_versions SET state='PLANNING',next_retry_at=NULL,invocation_id=?4
             WHERE project_id=?1 AND requirement_id=?2 AND version=?3",
            params![project, input.requirement_id, input.version, invocation_id],
        )?;
        tx.commit()?;
        self.observed_at = now;
        Ok(Some(PlanningJob {
            invocation_id,
            input,
        }))
    }

    pub fn planning_failed(
        &mut self,
        job: &PlanningJob,
        failure: PlanFailure,
    ) -> Result<PlanningResult> {
        let tx = self.db.transaction()?;
        if !job.current(&tx)? {
            return Ok(PlanningResult::Superseded);
        }
        let now = observe_time(&tx, (self.clock)())?;
        let outcome = record_failure(&tx, job, failure, now)?;
        tx.commit()?;
        self.observed_at = now;
        Ok(outcome)
    }

    pub fn retry_planning(
        &mut self,
        call: Call<'_>,
        id: &str,
        version: u64,
        failure_id: &str,
    ) -> Result<AcceptedRequirement> {
        let notify = self.planning_notification(call.project);
        self.write(call, Role::Admin, "RetryPlanning", &(id, version, failure_id), |db, _, now| {
            let (current, open) = db.query_row(
                "SELECT version, state='PLAN_FAILED' AND failure_id IS ?3 FROM current_requirements
                 WHERE project_id=?1 AND requirement_id=?2",
                [call.project, id, failure_id], |r| Ok((r.get::<_,u64>(0)?, r.get::<_,bool>(1)?)),
            ).optional()?.ok_or(Rejection::MissingRequirement)?;
            if current != version || !open {
                return Err(Rejection::StaleFailure.into());
            }
            db.execute(
                "UPDATE planning_errors SET reopened_by=?4, reopened_at=?5
                 WHERE project_id=?1 AND requirement_id=?2 AND failure_id=?3",
                params![call.project,id,failure_id,call.caller,now],
            )?;
            // Keep the last diagnostic for the next invocation, even across
            // a manual reset of the budgets. Only the failure ID is closed.
            db.execute(
                "UPDATE requirement_versions SET state='PENDING_PLAN',failures=0,conflicts=0,
                 failure_id=NULL,next_retry_at=NULL WHERE project_id=?1 AND requirement_id=?2 AND version=?3",
                params![call.project,id,version],
            )?;
            Ok((AcceptedRequirement {
                requirement_id:id.to_owned(),requirement_version:version,state:PlanningState::PendingPlan,
            }, notify))
        })
    }
}

/// Caller has checked the invocation ID and the current requirement in this
/// transaction. A validation/process error breaks a sequence of conflicts.
pub(super) fn record_failure(
    db: &Connection,
    job: &PlanningJob,
    failure: PlanFailure,
    now: i64,
) -> Result<PlanningResult> {
    let v = job.input();
    let (failures, conflicts, message) = match failure {
        PlanFailure::Execution(message) => (v.failures + 1, 0, message),
        PlanFailure::Conflict(message) => (v.failures, v.conflicts + 1, message),
    };
    let stopped = failures >= BUDGET || conflicts >= BUDGET;
    let failure_id = stopped.then(|| uuid::Uuid::new_v4().to_string());
    // One and two second delays for consecutive retries in either budget.
    let attempts = if conflicts == 0 { failures } else { conflicts };
    let retry_at = if stopped {
        None
    } else {
        Some(
            now.checked_add(1000 * i64::from(attempts))
                .ok_or(Error::InvalidPolicy)?,
        )
    };
    db.execute(
        "INSERT INTO planning_errors(project_id,requirement_id,version,invocation_id,failed_at,
         message,is_conflict,failures,conflicts,failure_id) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
        params![v.project_id,v.requirement_id,v.version,job.invocation_id,now,message,conflicts>0,failures,conflicts,failure_id],
    )?;
    db.execute(
        "UPDATE requirement_versions SET state=?4,failures=?5,conflicts=?6,last_error=?7,
         failure_id=?8,next_retry_at=?9,invocation_id=NULL WHERE project_id=?1 AND requirement_id=?2 AND version=?3",
        params![v.project_id,v.requirement_id,v.version,if stopped {"PLAN_FAILED"}else{"PENDING_PLAN"},
            failures,conflicts,message,failure_id,retry_at],
    )?;
    Ok(match failure_id {
        Some(failure_id) => PlanningResult::Failed { failure_id },
        None => PlanningResult::RetryAt(retry_at.expect("a retry was scheduled")),
    })
}
