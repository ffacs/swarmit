use super::*;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub reason: String,
    pub help_request: Option<String>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedTask {
    pub task_id: String,
    pub node_version: u64,
    pub attempts_used: u32,
    pub attempts_allowed: u32,
    pub failed_at: i64,
    pub failure: Failure,
    pub guidance: Option<String>,
    pub successors: Vec<String>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRetried {
    pub task_id: String,
    pub node_version: u64,
    pub status: Status,
}

pub(super) struct Release {
    pub id: String,
    pub status: Status,
    version: u64,
}

impl Release {
    pub fn log_failure(&self, project: &str) {
        if self.status == Status::Failed {
            tracing::warn!(
                project_id = project,
                task_id = self.id,
                node_version = self.version,
                "task needs administrator attention"
            );
        }
    }

    pub fn publish(self, project: &str, schedule: &mut Schedule) {
        self.log_failure(project);
        schedule.apply_release(self.id, self.status);
    }
}

pub(super) fn release(db: &Connection, project: &str, id: String, retry: bool) -> Result<Release> {
    let (status, version) = db.query_row(
        "UPDATE tasks SET status=?3,node_version=node_version+1
         WHERE project_id=?1 AND task_id=?2 AND status='RUNNING' RETURNING status,node_version",
        [project, &id, if retry { "PENDING" } else { "FAILED" }],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok(Release {
        id,
        status,
        version,
    })
}

pub(super) fn report(
    db: &Connection,
    project: &str,
    binding: &Binding,
    now: i64,
    reason: &str,
    help: Option<&str>,
) -> Result<Release> {
    if reason.trim().is_empty() || help.is_some_and(|s| s.trim().is_empty()) {
        return Err(Rejection::InvalidFailure.into());
    }
    let remaining: bool = db.query_row(
        "UPDATE attempts SET outcome='FAILURE', ended_at=?3, reason=?4, help_request=?5
         WHERE project_id=?1 AND lease_id=?2 RETURNING attempt_no < attempt_limit",
        params![project, binding.lease_id, now, reason, help],
        |r| r.get(0),
    )?;
    release(
        db,
        project,
        binding.task_id.clone(),
        remaining && help.is_none(),
    )
}

pub(super) fn last_failure(db: &Connection, project: &str, task: &str) -> Result<Option<Failure>> {
    Ok(db
        .query_row(
            "SELECT reason,help_request FROM attempts WHERE project_id=?1 AND task_id=?2
         AND reason IS NOT NULL ORDER BY node_version DESC LIMIT 1",
            [project, task],
            |r| {
                Ok(Failure {
                    reason: r.get(0)?,
                    help_request: r.get(1)?,
                })
            },
        )
        .optional()?)
}

pub(super) fn guidance(db: &Connection, project: &str, task: &str) -> Result<Option<String>> {
    Ok(db
        .query_row(
            "SELECT guidance FROM task_retries WHERE project_id=?1 AND task_id=?2
         AND guidance IS NOT NULL ORDER BY node_version DESC LIMIT 1",
            [project, task],
            |r| r.get(0),
        )
        .optional()?)
}

impl Store {
    pub fn list_failed_tasks(&mut self, call: Call<'_>) -> Result<Vec<FailedTask>> {
        self.write(call, Role::Admin, "ListFailedTasks", &(), |db, schedule, now| {
            // The last Slave may have gone offline, leaving no future claim
            // to reclaim its lease. Replays bypass this step and keep their list.
            let expired = leases::expire(db, call.project, now)?;
            // A FAILED transition follows the final attempt's post-claim version.
            let mut query = db.prepare(
                "SELECT t.task_id,t.node_version,a.attempt_no,a.attempt_limit,a.ended_at,a.reason,a.help_request
                 FROM tasks t JOIN attempts a ON a.project_id=t.project_id AND a.task_id=t.task_id
                   AND a.node_version=t.node_version-1
                 WHERE t.project_id=?1 AND t.status='FAILED' ORDER BY a.ended_at,t.creation_order",
            )?;
            let mut failed = Vec::new();
            let mut rows = query.query([call.project])?;
            while let Some(row) = rows.next()? {
                let id: String = row.get(0)?;
                let mut successors: Vec<_> = schedule.into_iter()
                    .flat_map(|s| s.dependents(&id)).map(str::to_owned).collect();
                successors.sort_unstable();
                failed.push(FailedTask {
                    guidance: guidance(db, call.project, &id)?,
                    task_id: id,
                    node_version: row.get(1)?,
                    attempts_used: row.get(2)?,
                    attempts_allowed: row.get(3)?,
                    failed_at: row.get(4)?,
                    failure: Failure { reason: row.get(5)?, help_request: row.get(6)? },
                    successors,
                });
            }
            Ok((failed, move |schedule: &mut Schedule| {
                for update in expired {
                    update.publish(call.project, schedule);
                }
            }))
        })
    }

    pub fn retry_task(
        &mut self,
        call: Call<'_>,
        task: &str,
        expected_node_version: u64,
        reply: Option<&str>,
    ) -> Result<TaskRetried> {
        let limit = self.policy.max_attempts;
        self.write(call, Role::Admin, "RetryTask", &(task, expected_node_version, reply), |db, _, now| {
            let version = db.query_row(
                "SELECT node_version FROM tasks WHERE project_id=?1 AND task_id=?2 AND status='FAILED'",
                [call.project,task], |r|r.get::<_,u64>(0),
            ).optional()?;
            if version != Some(expected_node_version) {
                return Err(Rejection::StaleFailure.into());
            }
            let question = last_failure(db,call.project,task)?.and_then(|f| f.help_request);
            if (question.is_some() && reply.is_none()) || reply.is_some_and(|s| s.trim().is_empty()) {
                return Err(Rejection::InvalidGuidance.into());
            }
            let version = db.query_row(
                "UPDATE tasks SET status='PENDING',node_version=node_version+1
                 WHERE project_id=?1 AND task_id=?2 RETURNING node_version",
                [call.project, task], |r| r.get(0),
            )?;
            db.execute(
                "INSERT INTO task_retries(project_id,task_id,node_version,administrator,retried_at,
                     attempt_limit,guidance,reviewed_node_version)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                params![call.project, task, version, call.caller, now, limit, reply, expected_node_version],
            )?;
            Ok((
                TaskRetried { task_id:task.to_owned(), node_version:version, status:Status::Pending },
                move |schedule: &mut Schedule| schedule.apply_release(task.to_owned(), Status::Pending),
            ))
        })
    }
}
