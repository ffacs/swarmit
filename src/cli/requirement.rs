use super::{
    connect::{Project, json as write_json, text},
    request_file,
};
use anyhow::{Context, Result, bail, ensure};
use clap::{ArgGroup, Args, Subcommand};
use serde_json::json;
use std::{io::Write, path::PathBuf};
use swarmit::rpc::{self, PlanningState};

#[derive(Subcommand)]
pub enum Command {
    /// Submit a new requirement for planning.
    Submit {
        #[command(flatten)]
        goal: Goal,
        #[command(flatten)]
        project: Project,
    },
    /// Replace the goal at the version you reviewed.
    Revise {
        #[command(flatten)]
        reviewed: Reviewed,
        #[command(flatten)]
        goal: Goal,
    },
    /// Reopen one planning failure on the current version (administrator).
    RetryPlanning {
        #[command(flatten)]
        reviewed: Reviewed,
        /// The open failure ID shown in project status.
        #[arg(long)]
        failure_id: String,
    },
}

#[derive(Args)]
#[command(group(ArgGroup::new("input").required(true).args(["goal","goal_file"])))]
pub struct Goal {
    /// Plain text. Use --goal='- first item' for a leading hyphen.
    #[arg(long)]
    goal: Option<String>,
    /// UTF-8 text file. Use - for stdin. Whitespace is preserved.
    #[arg(long, value_name = "PATH")]
    goal_file: Option<PathBuf>,
}

impl Goal {
    fn read(self) -> Result<String> {
        match (self.goal, self.goal_file) {
            (Some(goal), None) => Ok(goal),
            (None, Some(path)) => {
                String::from_utf8(request_file(&path, "goal")?).context("expected a UTF-8 goal")
            }
            _ => bail!("supply one of --goal and --goal-file"),
        }
    }
}

#[derive(Args)]
pub struct Reviewed {
    requirement_id: String,
    /// Version shown in project status.
    #[arg(long)]
    expected_requirement_version: u64,
    #[command(flatten)]
    project: Project,
}

impl Command {
    pub async fn run(self) -> Result<()> {
        match self {
            Self::Submit { project, goal } => {
                let s = project.open()?;
                s.invoke(
                    &rpc::SubmitRequirementRequest {
                        project_id: s.project.clone(),
                        request_id: s.request_id.clone(),
                        goal: goal.read()?,
                    },
                    |mut c, r| async move { c.submit_requirement(r).await },
                    |out, reply, machine| {
                        ensure!(reply.requirement_version == 1, "invalid initial version");
                        saved(
                            out,
                            machine,
                            reply.requirement_id,
                            reply.requirement_version,
                            reply.state,
                        )
                    },
                )
                .await
            }
            Self::Revise { reviewed, goal } => {
                let s = reviewed.project.open()?;
                let body = rpc::ReviseRequirementRequest {
                    project_id: s.project.clone(),
                    request_id: s.request_id.clone(),
                    requirement_id: reviewed.requirement_id,
                    expected_requirement_version: reviewed.expected_requirement_version,
                    goal: goal.read()?,
                };
                s.invoke(
                    &body,
                    |mut c, r| async move { c.revise_requirement(r).await },
                    |out, reply, machine| {
                        ensure!(
                            reply.requirement_id == body.requirement_id
                                && body.expected_requirement_version.checked_add(1)
                                    == Some(reply.requirement_version),
                            "invalid revision receipt"
                        );
                        saved(
                            out,
                            machine,
                            reply.requirement_id,
                            reply.requirement_version,
                            reply.state,
                        )
                    },
                )
                .await
            }
            Self::RetryPlanning {
                reviewed,
                failure_id,
            } => {
                let s = reviewed.project.open()?;
                let body = rpc::RetryPlanningRequest {
                    project_id: s.project.clone(),
                    request_id: s.request_id.clone(),
                    requirement_id: reviewed.requirement_id,
                    expected_requirement_version: reviewed.expected_requirement_version,
                    failure_id,
                };
                s.invoke(
                    &body,
                    |mut c, r| async move { c.retry_planning(r).await },
                    |out, reply, machine| {
                        ensure!(
                            reply.requirement_id == body.requirement_id
                                && body.expected_requirement_version == reply.requirement_version,
                            "invalid planning retry receipt"
                        );
                        saved(
                            out,
                            machine,
                            reply.requirement_id,
                            reply.requirement_version,
                            reply.state,
                        )
                    },
                )
                .await
            }
        }
    }
}

fn saved(out: &mut dyn Write, machine: bool, id: String, version: u64, state: i32) -> Result<()> {
    let state = PlanningState::try_from(state)?;
    ensure!(
        !id.trim().is_empty() && version > 0 && state == PlanningState::PendingPlan,
        "invalid requirement receipt"
    );
    let state = state.as_str_name();
    if machine {
        return write_json(
            out,
            json!({"requirement_id":id,"requirement_version":version,"state":state}),
        );
    }
    writeln!(out, "{}  version {}  {state}", text(&id), version)?;
    Ok(())
}
