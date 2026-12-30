mod snapshot;

use super::connect::{Project, json, text, utc};
use anyhow::{Context, Result, ensure};
use clap::Args;
use serde::Serialize;
use std::{io::Write, time::Duration};
use swarmit::{
    rpc::{
        GetProjectActivityRequest, GetProjectMetricsRequest, GetProjectMetricsResponse,
        GetProjectStatusRequest, TaskState, WaitForStatusRequest,
    },
    schedule::Status as State,
    store::{Decision, ProjectActivity, ProjectStatus, SlaveActivity, TaskStatus},
};

#[derive(Args)]
pub struct Status {
    /// Show lifetime queue, execution, failure and retry statistics.
    #[arg(long, conflicts_with_all = ["activity", "wait", "current_only", "since"])]
    metrics: bool,
    /// Show connected Slaves and active leases (pass --details as admin for per-Slave info).
    #[arg(long, conflicts_with_all = ["metrics", "wait", "current_only", "since"])]
    activity: bool,
    /// Include per-Slave lease and heartbeat details (requires --activity and admin role).
    #[arg(long, requires = "activity")]
    details: bool,
    /// Omit historical DELETED and REPLACED tasks and return an incremental cursor.
    #[arg(long)]
    current_only: bool,
    /// Opaque cursor from a prior status response to fetch incremental changes.
    #[arg(long, value_name = "CURSOR")]
    since: Option<String>,
    /// Wait until project state satisfies the requested condition or --timeout-ms elapses.
    #[arg(long)]
    wait: bool,
    /// Wait until graph_version exceeds this value (requires --wait).
    #[arg(long, value_name = "VERSION", requires = "wait")]
    since_graph_version: Option<u64>,
    /// Wait until all listed tasks reach a terminal state or any fails (requires --wait).
    #[arg(long = "task", value_name = "ID", requires = "wait")]
    task_ids: Vec<String>,
    /// Wait until project_complete is true or pending_decisions is non-empty (requires --wait).
    #[arg(long, requires = "wait")]
    until_complete: bool,
    /// Maximum wait duration in milliseconds, 0..=300000 (requires --wait).
    #[arg(
        long,
        value_name = "MS",
        default_value_t = 30_000,
        value_parser = clap::value_parser!(u32).range(..=300_000),
        requires = "wait"
    )]
    timeout_ms: u32,
    #[command(flatten)]
    project: Project,
}

#[derive(Serialize)]
struct CursorStatus<'a> {
    cursor: &'a str,
    delta: bool,
    current_only: bool,
    #[serde(flatten)]
    status: &'a ProjectStatus,
}

#[derive(Serialize)]
struct WaitStatus<'a> {
    timed_out: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<&'a str>,
    delta: bool,
    current_only: bool,
    #[serde(flatten)]
    status: &'a ProjectStatus,
}

impl Status {
    pub fn wants_json(&self) -> bool {
        self.project.json
    }

    pub async fn run(self) -> Result<()> {
        let s = self.project.open()?;
        if self.metrics {
            let body = GetProjectMetricsRequest {
                project_id: s.project.clone(),
                request_id: s.request_id.clone(),
            };
            return s
                .invoke(
                    &body,
                    |mut c, r| async move { c.get_project_metrics(r).await },
                    |out, reply, machine| {
                        ensure!(
                            reply.project_id == body.project_id,
                            "unexpected project in metrics"
                        );
                        if machine {
                            json(out, reply)
                        } else {
                            metrics(out, &reply)
                        }
                    },
                )
                .await;
        }
        if self.activity {
            let body = GetProjectActivityRequest {
                project_id: s.project.clone(),
                request_id: s.request_id.clone(),
                details: self.details,
            };
            return s
                .invoke(
                    &body,
                    |mut c, r| async move { c.get_project_activity(r).await },
                    |out, reply, machine| {
                        ensure!(
                            reply.project_id == body.project_id,
                            "unexpected project in activity"
                        );
                        let view = ProjectActivity {
                            observed_at: reply.observed_at,
                            waiting_connections: reply.waiting_connections,
                            active_leases: reply.active_leases,
                            slaves: reply.has_slave_details.then(|| {
                                reply
                                    .slaves
                                    .into_iter()
                                    .map(|sl| SlaveActivity {
                                        holder: sl.holder,
                                        waiting_connections: sl.waiting_connections,
                                        task_id: sl.task_id,
                                        started_at: sl.started_at,
                                        last_heartbeat_at: sl.last_heartbeat_at,
                                        expires_at: sl.expires_at,
                                        progress_message: sl.progress_message,
                                        progress_percent: sl.progress_percent,
                                        progress_updated_at: sl.progress_updated_at,
                                    })
                                    .collect()
                            }),
                        };
                        if machine {
                            json(out, &view)
                        } else {
                            activity(out, &reply.project_id, &view)
                        }
                    },
                )
                .await;
        }
        if self.wait {
            let current_only = self.current_only;
            let body = WaitForStatusRequest {
                project_id: s.project.clone(),
                request_id: s.request_id.clone(),
                since_cursor: self.since,
                since_graph_version: self.since_graph_version,
                task_ids: self.task_ids,
                until_complete: self.until_complete,
                current_only,
                timeout_ms: self.timeout_ms,
            };
            let client_timeout = Duration::from_millis(u64::from(self.timeout_ms))
                .saturating_add(Duration::from_secs(10));
            return s
                .invoke_with_timeout(
                    &body,
                    client_timeout,
                    |mut c, r| async move { c.wait_for_status(r).await },
                    |out, reply, machine| {
                        let status = reply.status.context("missing status in wait response")?;
                        let decoded = snapshot::decode(&body.project_id, status)?;
                        if machine {
                            json(
                                out,
                                WaitStatus {
                                    timed_out: reply.timed_out,
                                    cursor: decoded.cursor.as_deref(),
                                    delta: decoded.delta,
                                    current_only,
                                    status: &decoded.status,
                                },
                            )
                        } else {
                            if reply.timed_out {
                                writeln!(out, "Timed out waiting for status change.")?;
                            }
                            report(out, &decoded.status)
                        }
                    },
                )
                .await;
        }
        let current_only = self.current_only;
        let body = GetProjectStatusRequest {
            project_id: s.project.clone(),
            request_id: s.request_id.clone(),
            current_only,
            since: self.since,
        };
        s.invoke(
            &body,
            |mut c, r| async move { c.get_project_status(r).await },
            |out, reply, machine| {
                let decoded = snapshot::decode(&body.project_id, reply)?;
                if machine {
                    if let Some(cursor) = decoded.cursor.as_deref() {
                        json(
                            out,
                            CursorStatus {
                                cursor,
                                delta: decoded.delta,
                                current_only,
                                status: &decoded.status,
                            },
                        )
                    } else {
                        json(out, &decoded.status)
                    }
                } else {
                    report(out, &decoded.status)
                }
            },
        )
        .await
    }
}

fn activity(out: &mut dyn Write, project: &str, a: &ProjectActivity) -> Result<()> {
    writeln!(out, "{}  observed at {}", text(project), utc(a.observed_at))?;
    writeln!(out, "Waiting Slaves   {}", a.waiting_connections)?;
    writeln!(out, "Active leases    {}", a.active_leases)?;
    if let Some(slaves) = &a.slaves {
        if !slaves.is_empty() {
            writeln!(out, "\nSlaves")?;
        }
        for sl in slaves {
            write!(
                out,
                "  {}  waiting {}",
                text(&sl.holder),
                sl.waiting_connections
            )?;
            if let Some(task) = &sl.task_id {
                write!(out, "  running {}", text(task))?;
            }
            if let Some(exp) = sl.expires_at {
                write!(out, "  expires {}", utc(exp))?;
            }
            if let Some(pct) = sl.progress_percent {
                write!(out, "  {pct}%")?;
            }
            if let Some(msg) = &sl.progress_message {
                write!(out, "  {}", text(msg))?;
            }
            writeln!(out)?;
        }
    }
    Ok(())
}

fn metrics(out: &mut dyn Write, m: &GetProjectMetricsResponse) -> Result<()> {
    let mean = |n: Option<f64>| n.map_or_else(|| "n/a".to_owned(), |n| format!("{n:.1} ms"));
    let rate =
        |r: Option<f64>| r.map_or_else(|| "n/a".to_owned(), |r| format!("{:.1}%", 100.0 * r));
    writeln!(
        out,
        "{}  observed at {}",
        text(&m.project_id),
        utc(m.observed_at)
    )?;
    writeln!(
        out,
        "Mean queue wait  {}  ({} samples)",
        mean(m.mean_queue_ms),
        m.queue_samples
    )?;
    writeln!(
        out,
        "Mean execution   {}  ({} samples)",
        mean(m.mean_execution_ms),
        m.execution_samples
    )?;
    writeln!(
        out,
        "Failure rate     {}  ({}/{} finished, {} expired)",
        rate(m.failure_rate),
        m.failed_attempts,
        m.finished_attempts,
        m.expired_attempts
    )?;
    writeln!(
        out,
        "Retry rate       {}  ({}/{} started)",
        rate(m.retry_rate),
        m.retry_attempts,
        m.attempts
    )?;
    Ok(())
}

fn report(out: &mut dyn Write, view: &ProjectStatus) -> Result<()> {
    let complete = if view.project_complete {
        "COMPLETE"
    } else {
        "INCOMPLETE"
    };
    let current = |t: &TaskStatus| !matches!(t.status, State::Deleted | State::Replaced);
    let total = view.tasks.iter().filter(|t| current(t)).count();
    let done = view
        .tasks
        .iter()
        .filter(|t| t.status == State::Done)
        .count();
    writeln!(
        out,
        "{}  {complete}  {done}/{total} tasks done",
        text(&view.project_id)
    )?;
    writeln!(
        out,
        "Graph version {}  observed at {}",
        view.graph_version,
        utc(view.observed_at)
    )?;
    if !view.pending_decisions.is_empty() {
        writeln!(out, "\nNeeds attention")?;
    }
    for Decision::Task {
        task_id,
        needs_answer,
    } in &view.pending_decisions
    {
        let action = if *needs_answer {
            "Needs help"
        } else {
            "Task failed"
        };
        writeln!(out, "  {action}  {}", text(task_id))?;
    }
    if total > 0 {
        writeln!(out, "\nTasks")?;
    }
    for t in view.tasks.iter().filter(|t| current(t)) {
        task(out, t)?;
    }
    if total != view.tasks.len() {
        writeln!(out, "\nTask history")?;
    }
    for t in view.tasks.iter().filter(|t| !current(t)) {
        task(out, t)?;
    }
    Ok(())
}

fn task(out: &mut dyn Write, t: &TaskStatus) -> Result<()> {
    if let Some(name) = &t.name {
        write!(out, "  {}", text(name))?;
    }
    write!(
        out,
        "  {}  version {}  {}",
        text(&t.task_id),
        t.node_version,
        TaskState::from(t.status).as_str_name()
    )?;
    if t.status == State::Pending {
        if t.unfinished.is_empty() {
            write!(out, "  Ready")?;
        } else {
            write!(out, "  Waiting for {}", ids(&t.unfinished))?;
        }
    }
    if t.needs_answer {
        write!(out, "  Needs help")?;
    }
    let shown = t.status == State::Pending && t.depends_on == t.unfinished;
    if !t.depends_on.is_empty() && !shown {
        write!(out, "  Depends on {}", ids(&t.depends_on))?;
    }
    writeln!(out)?;
    for (name, id) in &t.replacements {
        writeln!(out, "    {} -> {}", text(name), text(id))?;
    }
    Ok(())
}

fn ids(list: &[String]) -> String {
    list.iter().map(|s| text(s)).collect::<Vec<_>>().join(", ")
}
