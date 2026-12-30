//! Project discovery and administration commands using the saved SSH login.
use anyhow::Result;
use clap::Subcommand;
use swarmit::rpc::{ListProjectsRequest, TriggerMaintenanceRequest};

use super::connect::{Project, json, text};

#[derive(Subcommand)]
pub enum Command {
    /// List configured projects accessible to this SSH identity and their granted roles.
    List(Project),
    /// Trigger an immediate Maintainer review for one project without waiting for the timer (admin only).
    TriggerMaintenance(Project),
}

impl Command {
    pub fn wants_json(&self) -> bool {
        match self {
            Self::List(project) | Self::TriggerMaintenance(project) => project.json,
        }
    }

    pub async fn run(self) -> Result<()> {
        match self {
            Self::List(project) => list(project).await,
            Self::TriggerMaintenance(project) => trigger_maintenance(project).await,
        }
    }
}

async fn trigger_maintenance(project: Project) -> Result<()> {
    let s = project.open()?;
    let body = TriggerMaintenanceRequest {
        project_id: s.project.clone(),
        request_id: s.request_id.clone(),
    };
    s.invoke(
        &body,
        |mut client, request| async move { client.trigger_maintenance(request).await },
        |out, reply, machine| {
            if machine {
                return json(
                    out,
                    serde_json::json!({
                        "project_id": reply.project_id,
                        "triggered": reply.triggered,
                    }),
                );
            }
            if reply.triggered {
                writeln!(out, "Triggered maintenance for {}", text(&reply.project_id))?;
            } else {
                writeln!(
                    out,
                    "No active Maintainer loop registered for {}",
                    text(&reply.project_id)
                )?;
            }
            Ok(())
        },
    )
    .await
}

async fn list(project: Project) -> Result<()> {
    let s = project.open()?;
    let body = ListProjectsRequest {
        request_id: s.request_id.clone(),
    };
    s.invoke(
        &body,
        |mut client, request| async move { client.list_projects(request).await },
        |out, reply, machine| {
            if machine {
                let items: Vec<serde_json::Value> = reply
                    .projects
                    .into_iter()
                    .map(|p| {
                        serde_json::json!({
                            "project_id": p.project_id,
                            "roles": p.roles,
                        })
                    })
                    .collect();
                return json(out, serde_json::json!({ "projects": items }));
            }
            if reply.projects.is_empty() {
                writeln!(out, "No accessible projects.")?;
                return Ok(());
            }
            for item in reply.projects {
                writeln!(
                    out,
                    "  {}  [{}]",
                    text(&item.project_id),
                    item.roles.join(", ")
                )?;
            }
            Ok(())
        },
    )
    .await
}
