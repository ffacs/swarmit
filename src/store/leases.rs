use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Notify, watch};

use super::*;

#[derive(Clone, Copy, Debug)]
pub struct LeasePolicy {
    pub duration_ms: i64,
    pub max_attempts: u32,
}

impl Default for LeasePolicy {
    fn default() -> Self {
        Self {
            duration_ms: 300_000,
            max_attempts: 3,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Binding {
    pub task_id: String,
    pub lease_id: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Assignment<Data = Vec<u8>> {
    pub binding: Binding,
    pub name: Option<String>,
    pub attempt_no: u32,
    pub attempt_limit: u32,
    pub expires_at: i64,
    pub snapshot_id: String,
    pub artifacts: Vec<PinnedArtifact>,
    pub payload: Data,
    pub inputs: BTreeMap<String, Data>,
    pub input_attachments: BTreeMap<String, Vec<Attachment>>,
    pub scope: Vec<Grant>,
    pub last_failure: Option<Failure>,
    pub retry_hint: Option<String>,
    pub timeout_ms: Option<u64>,
}

// A dispatch needs the wire size of each JSON value, whereas a claim
// needs the bytes. SQLite can answer length(BLOB) without reading its body.
pub(crate) trait InlineData: rusqlite::types::FromSql {
    const LENGTH_ONLY: bool;
    fn byte_len(&self) -> usize;
}

impl InlineData for Vec<u8> {
    const LENGTH_ONLY: bool = false;
    fn byte_len(&self) -> usize {
        self.len()
    }
}

impl InlineData for usize {
    const LENGTH_ONLY: bool = true;
    fn byte_len(&self) -> usize {
        *self
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Renewal {
    pub lease_id: String,
    pub expires_at: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Progress {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub percent: Option<u32>,
}

impl Progress {
    pub fn is_empty(&self) -> bool {
        self.message.is_none() && self.percent.is_none()
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blocker {
    pub task_id: String,
    pub reason: String,
}

/// Only a binding goes in a receipt. Every return of an assignment, including
/// a replay, must resolve its current deadline under the requesting holder.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Claim<T = Assignment> {
    Assigned(T),
    Wait {
        retry_after_ms: u32,
    },
    Blocked {
        blockers: Vec<Blocker>,
        retry_after_ms: u32,
    },
    Complete,
}

#[derive(Default)]
pub(super) struct Waiters {
    ready: Arc<Notify>,
    holders: HashMap<String, watch::Sender<()>>,
    earliest: Option<i64>,
}

impl Waiters {
    // Other streams for the same holder must recheck the instance and
    // receipt, even when a standalone poll did not change any task.
    pub(super) fn notify_holder(&self, id: &str) {
        if let Some(holder) = self.holders.get(id) {
            holder.send_replace(());
        }
    }

    pub(super) fn waiting(&self) -> impl Iterator<Item = (&str, u64)> {
        self.holders.iter().filter_map(|(holder, signal)| {
            let count = signal.receiver_count() as u64;
            (count > 0).then_some((holder.as_str(), count))
        })
    }

    pub(super) fn count(&self) -> u64 {
        self.waiting().map(|(_, count)| count).sum()
    }
}

pub(crate) struct Idle {
    pub ready: Arc<Notify>,
    pub changes: watch::Receiver<()>,
    pub expiry: Option<Instant>,
}

impl Store {
    fn earliest_expiry(&self, project: &str) -> Result<Option<i64>> {
        Ok(self
            .db
            .prepare_cached(
                "SELECT min(expires_at) FROM attempts WHERE project_id=?1 AND ended_at IS NULL",
            )?
            .query_row([project], |r| r.get(0))?)
    }

    pub(super) fn notify_waiters(&mut self, project: &str) {
        let Some(waiters) = self.dispatch_changes.get(project) else {
            return;
        };
        if waiters.holders.is_empty() {
            return;
        }
        // Wake idle consumers when ready work exists. If any ready task
        // requires capability tags, notify all waiting streams so matching
        // Slaves cannot miss a wakeup consumed by a non-matching Slave.
        let ready = self.schedule(project).map_or(0, Schedule::ready_count);
        if ready > 0 {
            if self
                .schedule(project)
                .is_some_and(Schedule::has_tagged_ready)
            {
                waiters.ready.notify_waiters();
            } else {
                let wake = ready.min(waiters.count().max(1) as usize);
                for _ in 0..wake {
                    waiters.ready.notify_one();
                }
            }
            return;
        }
        // A delayed deadline can use the earlier timer. Only transitions
        // into/out of WAIT, an earlier deadline or changed blockers need a
        // project-wide recheck. If the read fails, let each waiter retry.
        let earliest = self.earliest_expiry(project).unwrap_or(None);
        let waiters = self
            .dispatch_changes
            .get_mut(project)
            .expect("registered above");
        let previous = waiters.earliest;
        waiters.earliest = earliest;
        if matches!((previous, earliest), (Some(old), Some(new)) if old <= new) {
            return;
        }
        waiters.holders.retain(|_, signal| signal.send(()).is_ok());
    }

    /// Settle due timers before taking a live status snapshot. A normal
    /// refresh with no expired attempts performs only reads.
    pub(super) fn reclaim_due(&mut self, project: &str) -> Result<i64> {
        let now = (self.clock)().max(self.observed_at);
        if !self
            .db
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM attempts WHERE project_id=?1
             AND ended_at IS NULL AND expires_at<=?2)",
            )?
            .query_row(params![project, now], |r| r.get::<_, bool>(0))?
        {
            return Ok(now);
        }
        let tx = self.db.transaction()?;
        let now = observe_time(&tx, now)?;
        let expired = expire(&tx, project, now)?;
        tx.commit()?;
        self.observed_at = now;
        let schedule = self
            .schedules
            .get_mut(project)
            .expect("expired task has a project");
        for update in expired {
            update.publish(project, schedule);
        }
        self.maintenance_inputs.remove(project);
        self.notify_waiters(project);
        self.notify_status(project);
        self.try_cleanup_uploads(project);
        Ok(now)
    }

    pub fn claim_task(&mut self, call: Call<'_>) -> Result<Claim> {
        self.claim_with(call, None, usize::MAX, |task, _| Ok(task))
    }

    pub fn claim_task_with_capabilities(
        &mut self,
        call: Call<'_>,
        capabilities: &BTreeSet<String>,
    ) -> Result<Claim> {
        self.claim_with_capabilities(call, None, capabilities, usize::MAX, |task, _| Ok(task))
    }

    #[cfg(test)]
    pub(crate) fn dispatch<T>(
        &mut self,
        call: Call<'_>,
        claim: impl FnOnce(&mut Self) -> Result<Claim<T>>,
    ) -> Result<(Claim<T>, Option<Idle>)> {
        self.dispatch_with_capabilities(call, &BTreeSet::new(), claim)
    }

    pub(crate) fn dispatch_with_capabilities<T>(
        &mut self,
        call: Call<'_>,
        capabilities: &BTreeSet<String>,
        claim: impl FnOnce(&mut Self) -> Result<Claim<T>>,
    ) -> Result<(Claim<T>, Option<Idle>)> {
        call.authorize(Role::Slave)?;
        let start = Instant::now();
        let now = self.reclaim_due(call.project)?;
        if self
            .schedule(call.project)
            .is_some_and(|s| s.next_ready_for(capabilities).is_some())
            || self
                .db
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM attempts
                 WHERE project_id=?1 AND holder=?2 AND ended_at IS NULL)
                 OR EXISTS(SELECT 1 FROM receipts WHERE project_id=?1 AND caller_id=?2
                 AND method='ClaimTask' AND request_id=?3)",
                )?
                .query_row([call.project, call.caller, call.request_id], |r| {
                    r.get::<_, bool>(0)
                })?
        {
            return Ok((claim(self)?, None));
        }
        let expires_at = self.earliest_expiry(call.project)?;
        let expiry = expires_at.and_then(|end| {
            let delta = u64::try_from(end.saturating_sub(now)).unwrap_or(0);
            start.checked_add(Duration::from_millis(delta))
        });
        let has_unmatched_ready = self
            .schedule(call.project)
            .is_some_and(|s| s.ready_count() > 0);
        let claim = if has_unmatched_ready {
            Claim::Wait {
                retry_after_ms: 1000,
            }
        } else {
            empty_queue(&self.db, call.project)?
        };
        let waiters = self
            .dispatch_changes
            .entry(call.project.into())
            .or_default();
        if waiters.holders.len() > 64 {
            waiters.holders.retain(|_, tx| tx.receiver_count() > 0);
        }
        waiters.earliest = expires_at;
        let changes = waiters
            .holders
            .entry(call.caller.into())
            .or_default()
            .subscribe();
        Ok((
            claim,
            Some(Idle {
                changes,
                expiry,
                ready: waiters.ready.clone(),
            }),
        ))
    }

    /// Only the Master's own hard limit can fail a fresh attempt during
    /// preparation. Reusing an existing lease never consumes another try.
    pub(crate) fn claim_with<Data: InlineData, T>(
        &mut self,
        call: Call<'_>,
        instance: Option<&str>,
        max_bytes: usize,
        render: impl Fn(Assignment<Data>, i64) -> Result<T>,
    ) -> Result<Claim<T>> {
        self.claim_with_capabilities(call, instance, &BTreeSet::new(), max_bytes, render)
    }

    pub(crate) fn claim_with_capabilities<Data: InlineData, T>(
        &mut self,
        call: Call<'_>,
        instance: Option<&str>,
        capabilities: &BTreeSet<String>,
        max_bytes: usize,
        render: impl Fn(Assignment<Data>, i64) -> Result<T>,
    ) -> Result<Claim<T>> {
        let policy = self.policy;
        let storage_ready = self.storage.is_some();
        let mut prepared = None;
        let build = |db: &Connection, binding, now| {
            let task =
                Self::assignment(db, call, instance, binding, now, storage_ready, max_bytes)?;
            render(task, now)
        };
        let result = self.write(call, Role::Slave, "ClaimTask", &(), |db, schedule, now| {
            let expired = expire(db, call.project, now)?;
            let existing = db
                .query_row(
                    "SELECT task_id, lease_id FROM attempts
                 WHERE project_id=?1 AND holder=?2 AND ended_at IS NULL",
                    [call.project, call.caller],
                    |r| {
                        Ok(Binding {
                            task_id: r.get(0)?,
                            lease_id: r.get(1)?,
                        })
                    },
                )
                .optional()?;
            let mut claimed = None;
            let mut failed = None;
            let reply = if let Some(binding) = existing {
                prepared = Some(build(db, binding.clone(), now)?);
                Claim::Assigned(binding)
            } else if let Some((queue, head)) = schedule.and_then(|s| {
                next_after_expiry_for(s, &expired, capabilities).map(|head| (s, head))
            }) {
                let binding = start_attempt(db, call, instance, head, policy, now)?;
                claimed = Some(binding.task_id.clone());
                match build(db, binding.clone(), now) {
                    Ok(task) => {
                        prepared = Some(task);
                        Claim::Assigned(binding)
                    }
                    Err(Error::AssignmentTooLarge) => {
                        // Retrying on a different Slave cannot change the Master's
                        // limit. Retain inputs and expose a single actionable failure.
                        failed = Some(failures::report(
                            db,
                            call.project,
                            &binding,
                            now,
                            &format!("Master cannot send this assignment within {max_bytes} bytes"),
                            Some("Increase the Master and Slave response limits before adding a replacement task."),
                        )?);
                        let requeued = expired
                            .iter()
                            .filter(|u| u.status == Status::Pending)
                            .count();
                        if queue.ready_count() + requeued > 1 {
                            Claim::Wait { retry_after_ms: 1 }
                        } else {
                            empty_queue(db, call.project)?
                        }
                    }
                    Err(error) => return Err(error),
                }
            } else {
                let has_unmatched_ready = schedule.is_some_and(|s| s.ready_count() > 0)
                    || expired.iter().any(|u| u.status == Status::Pending);
                if has_unmatched_ready {
                    Claim::Wait {
                        retry_after_ms: 1000,
                    }
                } else {
                    empty_queue(db, call.project)?
                }
            };
            let caps_for_publish = capabilities.clone();
            Ok((reply, move |schedule: &mut Schedule| {
                for update in expired {
                    update.publish(call.project, schedule);
                }
                if let Some(id) = claimed {
                    schedule
                        .apply_claim_matching(&id, &caps_for_publish)
                        .expect("committed claim is the matching queue head");
                }
                if let Some(update) = failed {
                    update.publish(call.project, schedule);
                }
            }))
        })?;
        match result {
            Claim::Assigned(binding) => Ok(Claim::Assigned(match prepared {
                Some(task) => task,
                // A receipt stores only the binding. Re-check live time and
                // reconstruct the assignment from the original references.
                None => build(&self.db, binding, self.observed_at)?,
            })),
            Claim::Complete => Ok(Claim::Complete),
            Claim::Wait { retry_after_ms } => Ok(Claim::Wait { retry_after_ms }),
            Claim::Blocked {
                blockers,
                retry_after_ms,
            } => Ok(Claim::Blocked {
                blockers,
                retry_after_ms,
            }),
        }
    }

    fn assignment<Data: InlineData>(
        db: &Connection,
        call: Call<'_>,
        instance: Option<&str>,
        binding: Binding,
        now: i64,
        storage_ready: bool,
        max_bytes: usize,
    ) -> Result<Assignment<Data>> {
        let expires_at = live_expiry(db, call, &binding, now)?;
        // Check the instance on every live assignment, including a receipt
        // replay. Legacy attempts have no instance and only match a legacy call.
        let (payload, scope, name, attempt_no, attempt_limit): (
            Data,
            Vec<u8>,
            Option<String>,
            u32,
            u32,
        ) = db
            .query_row(
                "SELECT CASE WHEN ?5 THEN length(t.payload) ELSE t.payload END,
                        t.scope, n.name, a.attempt_no, a.attempt_limit
                 FROM tasks t
                 JOIN attempts a ON a.project_id=t.project_id AND a.task_id=t.task_id AND a.lease_id=?3
                 LEFT JOIN task_names n ON n.project_id=t.project_id AND n.task_id=t.task_id
                 WHERE t.project_id=?1 AND t.task_id=?2
                 AND (SELECT instance_id FROM attempt_details
                      WHERE project_id=?1 AND lease_id=?3) IS ?4",
                params![
                    call.project,
                    binding.task_id,
                    binding.lease_id,
                    instance,
                    Data::LENGTH_ONLY
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()?
            .ok_or(Rejection::InstanceConflict)?;
        let mut budget = max_bytes
            .checked_sub(payload.byte_len())
            .ok_or(Error::AssignmentTooLarge)?;
        let (snapshot_id, artifacts) = artifacts::pinned(db, call.project, &binding.lease_id)?;
        let input_attachments =
            attachments::inputs(db, call.project, &binding.task_id, &mut budget)?;
        if !input_attachments.is_empty() && !storage_ready {
            return Err(Error::StorageUnavailable);
        }
        let retry_hint: Option<String> = db
            .prepare_cached(
                "SELECT hint FROM task_retry_overrides WHERE project_id=?1 AND task_id=?2",
            )?
            .query_row([call.project, &binding.task_id], |r| r.get(0))
            .optional()?
            .flatten();
        let timeout_ms: Option<u64> = db
            .prepare_cached(
                "SELECT timeout_ms FROM task_options WHERE project_id=?1 AND task_id=?2",
            )?
            .query_row([call.project, &binding.task_id], |r| {
                r.get::<_, Option<i64>>(0)
            })
            .optional()?
            .flatten()
            .map(|ms| ms as u64);
        Ok(Assignment {
            snapshot_id,
            artifacts,
            last_failure: failures::last_failure(db, call.project, &binding.task_id)?,
            retry_hint,
            timeout_ms,
            inputs: delivery::current_inputs(db, call.project, &binding.task_id, budget)?,
            input_attachments,
            binding,
            name,
            attempt_no,
            attempt_limit,
            expires_at,
            payload,
            scope: serde_json::from_slice(&scope)?,
        })
    }

    pub fn renew_lease(&mut self, call: Call<'_>, binding: &Binding) -> Result<Renewal> {
        self.renew_lease_with_progress(call, binding, None)
    }

    pub fn renew_lease_with_progress(
        &mut self,
        call: Call<'_>,
        binding: &Binding,
        progress: Option<&Progress>,
    ) -> Result<Renewal> {
        const MAX_PROGRESS_MESSAGE_BYTES: usize = 512;
        #[derive(Serialize)]
        #[serde(untagged)]
        enum RenewInput<'a> {
            Basic(&'a Binding),
            WithProgress(&'a Binding, &'a Progress),
        }
        let progress = progress.filter(|p| !p.is_empty());
        let input = match progress {
            Some(p) => RenewInput::WithProgress(binding, p),
            None => RenewInput::Basic(binding),
        };
        let duration = self.policy.duration_ms;
        let mut renewed = None;
        self.write(call, Role::Slave, "RenewLease", &input, |db, _, now| {
            if let Some(p) = progress {
                if p.percent.is_some_and(|pct| pct > 100) {
                    return Err(Rejection::InvalidDelivery.into());
                }
                if let Some(msg) = &p.message
                    && (msg.trim().is_empty() || msg.len() > MAX_PROGRESS_MESSAGE_BYTES)
                {
                    return Err(Rejection::InvalidDelivery.into());
                }
            }
            let current = live_expiry(db, call, binding, now)?;
            let deadline = current.max(now.checked_add(duration).ok_or(Error::InvalidPolicy)?);
            db.prepare_cached(
                "UPDATE attempts SET expires_at=?3 WHERE project_id=?1 AND lease_id=?2",
            )?
            .execute(params![call.project, binding.lease_id, deadline])?;
            db.prepare_cached(
                "INSERT INTO lease_heartbeats(project_id,lease_id,last_heartbeat_at) VALUES (?1,?2,?3)
                 ON CONFLICT(project_id,lease_id) DO UPDATE SET last_heartbeat_at=excluded.last_heartbeat_at",
            )?
            .execute(params![call.project, binding.lease_id, now])?;
            if let Some(p) = progress {
                db.prepare_cached(
                    "INSERT INTO lease_progress(project_id, lease_id, message, percent, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(project_id, lease_id) DO UPDATE SET
                       message=COALESCE(excluded.message, lease_progress.message),
                       percent=COALESCE(excluded.percent, lease_progress.percent),
                       updated_at=excluded.updated_at",
                )?
                .execute(params![
                    call.project,
                    binding.lease_id,
                    p.message.as_deref(),
                    p.percent.map(i64::from),
                    now
                ])?;
            }
            renewed = Some(deadline);
            Ok(((), |_: &mut Schedule| {}))
        })?;
        let expires_at = match renewed {
            Some(deadline) => deadline,
            None => live_expiry(&self.db, call, binding, self.observed_at)?,
        };
        Ok(Renewal {
            lease_id: binding.lease_id.clone(),
            expires_at,
        })
    }
}

pub(super) fn live_expiry(
    db: &Connection,
    call: Call<'_>,
    binding: &Binding,
    now: i64,
) -> Result<i64> {
    db.prepare_cached(
        "SELECT a.expires_at FROM attempts a JOIN tasks t USING (project_id, task_id)
         WHERE a.project_id=?1 AND a.task_id=?2 AND a.lease_id=?3 AND a.holder=?4
         AND a.ended_at IS NULL AND a.expires_at>?5
         AND t.status='RUNNING' AND t.node_version=a.node_version",
    )?
    .query_row(
        params![
            call.project,
            binding.task_id,
            binding.lease_id,
            call.caller,
            now
        ],
        |r| r.get(0),
    )
    .optional()?
    .ok_or_else(|| Rejection::LeaseLost.into())
}

fn start_attempt(
    db: &Connection,
    call: Call<'_>,
    instance: Option<&str>,
    task: &str,
    policy: LeasePolicy,
    now: i64,
) -> Result<Binding> {
    let expires_at = now
        .checked_add(policy.duration_ms)
        .ok_or(Error::InvalidPolicy)?;
    let lease_id = uuid::Uuid::new_v4().to_string();
    let version: u64 = db.query_row(
        "UPDATE tasks SET status='RUNNING',node_version=node_version+1
         WHERE project_id=?1 AND task_id=?2 AND status='PENDING' RETURNING node_version",
        [call.project, task],
        |r| r.get(0),
    )?;
    // Carry the original limit across automatic retries, even after a
    // policy change. When an administrator reopened a failed task via
    // RetryTask, start a fresh attempt cycle with the requested budget.
    let retry_override: Option<u32> = db
        .query_row(
            "SELECT attempt_limit FROM task_retry_overrides
             WHERE project_id=?1 AND task_id=?2 AND retry_node_version=?3",
            params![call.project, task, version.saturating_sub(1)],
            |r| r.get(0),
        )
        .optional()?;
    let (used, limit) = match retry_override {
        Some(limit) => (0, limit),
        None => db
            .query_row(
                "SELECT attempt_no, attempt_limit FROM (
                    SELECT attempt_no, attempt_limit, help_request FROM attempts
                    WHERE project_id=?1 AND task_id=?2 ORDER BY node_version DESC LIMIT 1
                 ) WHERE attempt_no < attempt_limit AND help_request IS NULL",
                [call.project, task],
                |r| Ok((r.get::<_, u32>(0)?, r.get::<_, u32>(1)?)),
            )
            .optional()?
            .unwrap_or((0, policy.max_attempts)),
    };
    db.execute(
        "INSERT INTO attempts(project_id,task_id,lease_id,holder,node_version,expires_at,attempt_limit,attempt_no)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
        params![call.project, task, lease_id, call.caller, version, expires_at, limit, used+1],
    )?;
    db.execute(
        "INSERT INTO attempt_details(project_id,lease_id,instance_id,started_at)
         VALUES (?1,?2,?3,?4)",
        params![call.project, lease_id, instance, now],
    )?;
    db.execute(
        "UPDATE queue_entries SET lease_id=?3 WHERE project_id=?1 AND task_id=?2 AND lease_id IS NULL",
        [call.project, task, &lease_id],
    )?;
    delivery::bind_inputs(db, call.project, task)?;
    artifacts::pin(db, call.project, task, &lease_id)?;
    Ok(Binding {
        task_id: task.to_owned(),
        lease_id,
    })
}

/// A fresh claim must see the original priority of retries in its own transaction.
/// Compare just the old matching queue head and the newly eligible matching tasks.
fn next_after_expiry_for<'a>(
    schedule: &'a Schedule,
    expired: &'a [failures::Release],
    capabilities: &BTreeSet<String>,
) -> Option<&'a str> {
    use std::cmp::Reverse;
    schedule
        .next_ready_for(capabilities)
        .into_iter()
        .chain(
            expired
                .iter()
                .filter(|update| update.status == Status::Pending)
                .map(|update| update.id.as_str())
                .filter(|id| {
                    schedule
                        .node(id)
                        .is_some_and(|node| node.matches(capabilities))
                }),
        )
        .min_by_key(|id| {
            let node = schedule.node(id).expect("active task exists");
            (Reverse(node.priority), node.creation_order, *id)
        })
}

pub(super) fn expire(db: &Connection, project: &str, now: i64) -> Result<Vec<failures::Release>> {
    let mut statement = db.prepare(
        "UPDATE attempts SET ended_at=expires_at,outcome='EXPIRED',reason='Lease expired'
         WHERE project_id=?1 AND ended_at IS NULL AND expires_at<=?2
         RETURNING task_id, attempt_no < attempt_limit",
    )?;
    let expired = statement
        .query_map(params![project, now], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut updates = Vec::with_capacity(expired.len());
    for (id, retry) in expired {
        updates.push(failures::release(db, project, id, retry)?);
    }
    Ok(updates)
}

fn empty_queue<T>(db: &Connection, project: &str) -> Result<Claim<T>> {
    let running = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM attempts WHERE project_id=?1 AND ended_at IS NULL)
         OR EXISTS(SELECT 1 FROM maintenance_runs WHERE project_id=?1 AND result IS NULL)",
        [project],
        |r| r.get::<_, bool>(0),
    )?;
    if running {
        return Ok(Claim::Wait {
            retry_after_ms: 1000,
        });
    }
    if status::complete(db, project)? {
        return Ok(Claim::Complete);
    }
    let blockers = db
        .prepare(
            "SELECT t.task_id, (SELECT reason FROM attempts a WHERE a.project_id=t.project_id
          AND a.task_id=t.task_id ORDER BY a.node_version DESC LIMIT 1)
         FROM tasks t WHERE project_id=?1 AND status='FAILED' ORDER BY creation_order",
        )?
        .query_map([project], |r| {
            Ok(Blocker {
                task_id: r.get(0)?,
                reason: r.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(Claim::Blocked {
        blockers,
        retry_after_ms: 10_000,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    #[test]
    fn an_idle_receipt_only_notifies_streams_for_the_same_holder() {
        let mut store = Store::open(":memory:").unwrap();
        let watch = |caller| Call {
            project: "p",
            caller,
            request_id: "watch",
            role: Role::Slave,
        };
        let mut subscribe = |caller| {
            let (_, idle) = store
                .dispatch(watch(caller), |_| -> Result<Claim> { panic!() })
                .unwrap();
            idle.unwrap()
        };
        let a = subscribe("a");
        let b = subscribe("b");
        assert_eq!(store.claim_task(watch("a")).unwrap(), Claim::Complete);
        assert!(a.changes.has_changed().unwrap());
        assert!(!b.changes.has_changed().unwrap());
    }

    #[tokio::test]
    async fn a_busy_project_only_wakes_one_candidate_and_other_streams_for_the_holder() {
        let mut store = Store::open_with_clock(":memory:", LeasePolicy::default(), || 0).unwrap();
        let call = |caller, request_id| Call {
            project: "p",
            caller,
            request_id,
            role: Role::Slave,
        };
        let add = |s: &mut Store, key| {
            s.add_task(
                Call {
                    role: Role::Admin,
                    ..call("admin", key)
                },
                &NewTask {
                    payload: b"true".to_vec(),
                    depends_on: vec![],
                    scope: vec![],
                },
            )
            .unwrap();
        };
        add(&mut store, "busy");
        store.claim_task(call("busy", "take")).unwrap();
        let mut idle = vec![];
        for id in ["a", "b", "c", "d"] {
            let (state, stream) = store
                .dispatch(call(id, "watch"), |_| -> Result<Claim> { panic!() })
                .unwrap();
            assert!(matches!(state, Claim::Wait { .. }));
            idle.push(stream.unwrap());
        }
        add(&mut store, "new");
        assert!(idle.iter().all(|s| !s.changes.has_changed().unwrap()));
        assert_eq!(
            idle.iter()
                .filter(|s| s.ready.notified().now_or_never().is_some())
                .count(),
            1
        );
        store.claim_task(call("b", "take")).unwrap();
        for (index, stream) in idle.iter().enumerate() {
            assert_eq!(stream.changes.has_changed().unwrap(), index == 1);
        }
        drop(idle);
        assert_eq!(store.dispatch_changes["p"].count(), 0);
    }
}
