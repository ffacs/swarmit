use crate::cli::connect::{Project, json, text};
use anyhow::{Context, Result, ensure};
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
            .enumerate()
            .map(|(index, mut fields)| {
                let id = fields
                    .require("id")
                    .with_context(|| format!("tasks[{index}]"))?;
                task(fields, id, false).with_context(|| format!("tasks[{index}]"))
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

    pub async fn rebuild(self) -> Result<()> {
        use swarmit::schedule::Status;
        let session = self.project.open()?;
        let bytes = crate::cli::request_file(&self.file, "task export")?;
        let mut document = JsonFields::parse(&bytes)?;
        let project_id: String = document.require("project_id")?;
        ensure!(
            project_id == session.project,
            "export belongs to a different project"
        );
        let root_task_id: String = document.require("root_task_id")?;
        let graph_version = document.require("graph_version")?;
        let _: ConfigObject<swarmit::store::Failure> = document.require("failure")?;
        let add: Vec<String> = document.require("add_order")?;
        let delete: Vec<String> = document.require("delete_order")?;
        ensure!(
            add.first() == Some(&root_task_id) && add.iter().rev().eq(&delete),
            "inconsistent export order"
        );
        let mut node_versions = BTreeMap::new();
        let mut tasks = Vec::new();
        for (index, mut fields) in document.objects("tasks")?.into_iter().enumerate() {
            let id: String = fields
                .require("task_id")
                .with_context(|| format!("tasks[{index}]"))?;
            let status: Status = fields
                .require("status")
                .with_context(|| format!("tasks[{index}]"))?;
            let version = fields
                .require("node_version")
                .with_context(|| format!("tasks[{index}]"))?;
            let expected = if id == root_task_id {
                Status::Failed
            } else {
                Status::Pending
            };
            ensure!(
                status == expected
                    && add.get(tasks.len()) == Some(&id)
                    && node_versions.insert(id.clone(), version).is_none(),
                "inconsistent task in export at tasks[{index}]"
            );
            tasks.push(task(fields, id, true).with_context(|| format!("tasks[{index}]"))?);
        }
        ensure!(tasks.len() == add.len(), "incomplete export");
        let body = document.finish(rpc::RebuildTasksRequest {
            project_id,
            request_id: session.request_id.clone(),
            root_task_id,
            graph_version,
            node_versions,
            tasks,
        })?;
        session
            .invoke(
                &body,
                |mut client, request| async move { client.rebuild_tasks(request).await },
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

fn task(mut fields: JsonFields<'_>, id: String, exported: bool) -> Result<rpc::BatchTask> {
    let deps = fields.optional("depends_on")?;
    let scope = fields.optional::<Vec<ConfigObject<Grant>>>("scope")?;
    ensure!(
        !exported || (deps.is_some() && scope.is_some()),
        "missing dependencies or scope in export"
    );
    let node = rpc::BatchTask {
        id,
        name: fields.optional("name")?,
        payload: Some(fields.take("payload")?.as_bytes().to_vec()),
        depends_on: deps.unwrap_or_default(),
        scope: scope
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
