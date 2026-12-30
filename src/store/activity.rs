use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectActivity {
    pub observed_at: i64,
    pub waiting_connections: u64,
    pub active_leases: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slaves: Option<Vec<SlaveActivity>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlaveActivity {
    pub holder: String,
    pub waiting_connections: u64,
    pub task_id: Option<String>,
    pub started_at: Option<i64>,
    pub last_heartbeat_at: Option<i64>,
    pub expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_percent: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_updated_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskHistory {
    pub task_id: String,
    pub node_version: u64,
    pub observed_at: i64,
    pub attempts: Vec<Attempt>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attempt {
    pub attempt_no: u32,
    pub attempt_limit: u32,
    pub holder: String,
    pub started_at: Option<i64>,
    pub expires_at: i64,
    pub ended_at: Option<i64>,
    pub outcome: Option<String>,
    pub reason: Option<String>,
    pub help_request: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostics: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_percent: Option<u32>,
}

#[derive(Serialize)]
pub(crate) struct TimelineEntry {
    pub task_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub attempt_no: u32,
    pub attempt_limit: u32,
    pub holder: String,
    pub queued_at: Option<i64>,
    pub started_at: Option<i64>,
    pub ended_at: Option<i64>,
    pub expires_at: i64,
    pub outcome: Option<String>,
}

impl Store {
    pub fn project_activity(&mut self, call: Call<'_>, details: bool) -> Result<ProjectActivity> {
        call.authorize(if details { Role::Admin } else { Role::Member })?;
        let observed_at = self.reclaim_due(call.project)?;
        if details {
            return self.slave_activity(call.project, observed_at);
        }
        // Only an idle WaitForTask stream owns a receiver. Assignment or
        // cancellation drops it without a separate Slave registry or ping.
        let waiting_connections = self
            .dispatch_changes
            .get(call.project)
            .map_or(0, |changes| changes.count());
        let active_leases = self.db.query_row(
            "SELECT count(*) FROM attempts WHERE project_id=?1 AND ended_at IS NULL",
            [call.project],
            |row| row.get(0),
        )?;
        Ok(ProjectActivity {
            observed_at,
            waiting_connections,
            active_leases,
            slaves: None,
        })
    }

    fn slave_activity(&self, project: &str, observed_at: i64) -> Result<ProjectActivity> {
        let mut slaves = BTreeMap::new();
        let mut waiting_connections = 0;
        if let Some(waiters) = self.dispatch_changes.get(project) {
            for (holder, count) in waiters.waiting() {
                waiting_connections += count;
                slaves.insert(
                    holder.to_owned(),
                    SlaveActivity {
                        holder: holder.to_owned(),
                        waiting_connections: count,
                        task_id: None,
                        started_at: None,
                        last_heartbeat_at: None,
                        expires_at: None,
                        progress_message: None,
                        progress_percent: None,
                        progress_updated_at: None,
                    },
                );
            }
        }
        let mut active_leases = 0;
        let mut statement = self.db.prepare_cached(
            "SELECT a.holder,a.task_id,d.started_at,h.last_heartbeat_at,a.expires_at,
                    p.message,p.percent,p.updated_at
             FROM attempts a LEFT JOIN attempt_details d USING(project_id,lease_id)
             LEFT JOIN lease_heartbeats h USING(project_id,lease_id)
             LEFT JOIN lease_progress p USING(project_id,lease_id)
             WHERE a.project_id=?1 AND a.ended_at IS NULL",
        )?;
        let mut rows = statement.query([project])?;
        while let Some(row) = rows.next()? {
            let holder: String = row.get(0)?;
            let waiting = slaves.get(&holder).map_or(0, |s| s.waiting_connections);
            active_leases += 1;
            slaves.insert(
                holder.clone(),
                SlaveActivity {
                    holder,
                    waiting_connections: waiting,
                    task_id: row.get(1)?,
                    started_at: row.get(2)?,
                    last_heartbeat_at: row.get(3)?,
                    expires_at: row.get(4)?,
                    progress_message: row.get(5)?,
                    progress_percent: row.get::<_, Option<i64>>(6)?.map(|p| p as u32),
                    progress_updated_at: row.get(7)?,
                },
            );
        }
        Ok(ProjectActivity {
            observed_at,
            waiting_connections,
            active_leases,
            slaves: Some(slaves.into_values().collect()),
        })
    }

    pub fn task_history(&mut self, call: Call<'_>, task: &str) -> Result<TaskHistory> {
        call.authorize(Role::Admin)?;
        let observed_at = self.reclaim_due(call.project)?;
        let node_version = self
            .db
            .query_row(
                "SELECT node_version FROM tasks WHERE project_id=?1 AND task_id=?2",
                [call.project, task],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(Rejection::MissingTask)?;
        // Attempt numbers can restart in legacy projects. The post-claim
        // node version preserves the order even for equal timestamps.
        let attempts = self
            .db
            .prepare(
                "SELECT a.attempt_no,a.attempt_limit,a.holder,d.started_at,a.expires_at,
                    a.ended_at,a.outcome,a.reason,a.help_request,ad.diagnostics,
                    p.message,p.percent
                 FROM attempts a LEFT JOIN attempt_details d USING(project_id,lease_id)
                 LEFT JOIN attempt_diagnostics ad USING(project_id,lease_id)
                 LEFT JOIN lease_progress p USING(project_id,lease_id)
                 WHERE a.project_id=?1 AND a.task_id=?2 ORDER BY a.node_version DESC",
            )?
            .query_map([call.project, task], |row| {
                Ok(Attempt {
                    attempt_no: row.get(0)?,
                    attempt_limit: row.get(1)?,
                    holder: row.get(2)?,
                    started_at: row.get(3)?,
                    expires_at: row.get(4)?,
                    ended_at: row.get(5)?,
                    outcome: row.get(6)?,
                    reason: row.get(7)?,
                    help_request: row.get(8)?,
                    diagnostics: row.get(9)?,
                    progress_message: row.get(10)?,
                    progress_percent: row.get::<_, Option<i64>>(11)?.map(|p| p as u32),
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(TaskHistory {
            task_id: task.into(),
            node_version,
            observed_at,
            attempts,
        })
    }

    /// Stream attempts from newest to oldest so callers can stop once a
    /// response budget is reached without losing recent activity.
    pub(crate) fn project_timeline(
        &mut self,
        call: Call<'_>,
        mut accept: impl FnMut(TimelineEntry) -> bool,
    ) -> Result<(i64, bool)> {
        call.authorize(Role::Admin)?;
        let observed_at = self.reclaim_due(call.project)?;
        let mut statement = self.db.prepare_cached(
            "SELECT a.task_id,n.name,a.attempt_no,a.attempt_limit,a.holder,
                    q.queued_at,d.started_at,a.ended_at,a.expires_at,a.outcome
             FROM attempts a
             LEFT JOIN attempt_details d USING(project_id,lease_id)
             LEFT JOIN queue_entries q USING(project_id,lease_id)
             LEFT JOIN task_names n USING(project_id,task_id)
             WHERE a.project_id=?1
             ORDER BY COALESCE(d.started_at,a.ended_at,a.expires_at) DESC,
                      a.node_version DESC, a.task_id DESC",
        )?;
        let mut rows = statement.query([call.project])?;
        let mut truncated = false;
        while let Some(row) = rows.next()? {
            let entry = TimelineEntry {
                task_id: row.get(0)?,
                name: row.get(1)?,
                attempt_no: row.get(2)?,
                attempt_limit: row.get(3)?,
                holder: row.get(4)?,
                queued_at: row.get(5)?,
                started_at: row.get(6)?,
                ended_at: row.get(7)?,
                expires_at: row.get(8)?,
                outcome: row.get(9)?,
            };
            if !accept(entry) {
                truncated = true;
                break;
            }
        }
        Ok((observed_at, truncated))
    }
}
