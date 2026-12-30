use crate::cli::connect::{Project, json, text};
use anyhow::{Result, ensure};
use clap::Args;
use std::{collections::BTreeMap, io::Write, path::PathBuf};
use swarmit::{ConfigObject, JsonFields, rpc, store::Grant};

#[derive(Args)]
pub struct Batch {
    /// JSON document containing the tasks. Use - for stdin.
    #[arg(long, value_name = "PATH")]
    file: PathBuf,
    #[command(flatten)]
    project: Project,
}

impl Batch {
    pub async fn add(self) -> Result<()> {
        let session = self.project.open()?;
        let bytes = crate::cli::request_file(&self.file, "batch")?;
        let mut document = JsonFields::parse(&bytes)?;
        let tasks = document
            .objects("tasks")?
            .into_iter()
            .map(|mut fields| {
                let id = fields.require("id")?;
                task(fields, id)
            })
            .collect::<Result<Vec<_>>>()?;
        let body = document.finish(rpc::AddTasksRequest {
            project_id: session.project.clone(),
            request_id: session.request_id.clone(),
            tasks,
        })?;
        session
            .invoke(
                &body,
                |mut client, request| async move { client.add_tasks(request).await },
                |out, reply, machine| {
                    saved(
                        out,
                        &body.tasks,
                        reply.graph_version,
                        reply.mapping,
                        machine,
                    )
                },
            )
            .await
    }
}

fn task(mut fields: JsonFields<'_>, id: String) -> Result<rpc::BatchTask> {
    let node = rpc::BatchTask {
        id,
        payload: Some(fields.take("payload")?.as_bytes().to_vec()),
        depends_on: fields.ids("depends_on")?,
        scope: fields
            .optional::<Vec<ConfigObject<Grant>>>("scope")?
            .unwrap_or_default()
            .into_iter()
            .map(|g| g.0.into())
            .collect(),
    };
    Ok(fields.finish(node)?)
}

fn saved(
    out: &mut dyn Write,
    tasks: &[rpc::BatchTask],
    graph_version: u64,
    mapping: BTreeMap<String, String>,
    machine: bool,
) -> Result<()> {
    ensure!(
        graph_version > 0
            && !tasks.is_empty()
            && mapping.len() == tasks.len()
            && tasks
                .iter()
                .all(|t| mapping.get(&t.id).is_some_and(|id| !id.trim().is_empty())),
        "invalid batch receipt"
    );
    if machine {
        return json(
            out,
            swarmit::store::BatchCreated {
                graph_version,
                mapping,
            },
        );
    }
    writeln!(out, "Graph version {graph_version}")?;
    for (local, permanent) in mapping {
        writeln!(out, "{}  {}", text(&local), text(&permanent))?;
    }
    Ok(())
}
