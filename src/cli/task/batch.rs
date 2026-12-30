use crate::cli::connect::{Project, json, text};
use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use std::{
    collections::{BTreeMap, HashSet},
    io::Write,
    path::PathBuf,
};
use swarmit::{
    ConfigObject, JsonFields, rpc,
    store::{Grant, TaskExport},
};

#[derive(Args)]
pub struct Batch {
    /// JSON document containing the tasks. Use - for stdin.
    #[arg(long, value_name = "PATH")]
    file: PathBuf,
    #[command(flatten)]
    pub(super) project: Project,
}

#[derive(Args)]
pub struct PatchRebuild {
    /// Failed root task ID to export, patch, and atomically rebuild.
    #[arg(value_name = "ID")]
    task_id: String,
    /// JSON patch document with optional expected_graph_version, updates, remove, and add. Use - for stdin.
    #[arg(long, value_name = "PATH")]
    file: PathBuf,
    #[command(flatten)]
    pub(super) project: Project,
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
        let replace_subgraph = document
            .optional::<bool>("replace_subgraph")?
            .unwrap_or(false);
        let (node_versions, tasks) = if replace_subgraph {
            let _: Option<ConfigObject<swarmit::store::Failure>> = document.optional("failure")?;
            let _: Option<Vec<String>> = document.optional("add_order")?;
            let _: Option<Vec<String>> = document.optional("delete_order")?;
            let node_versions: BTreeMap<String, u64> = document.require("node_versions")?;
            ensure!(
                node_versions.contains_key(&root_task_id),
                "node_versions must include root_task_id"
            );
            let mut tasks = Vec::new();
            for (index, mut fields) in document.objects("tasks")?.into_iter().enumerate() {
                let id: String = match fields.optional::<String>("id")? {
                    Some(id) => id,
                    None => fields
                        .require("task_id")
                        .with_context(|| format!("tasks[{index}]"))?,
                };
                let _: Option<Status> = fields.optional("status")?;
                let _: Option<u64> = fields.optional("node_version")?;
                tasks.push(task(fields, id, false).with_context(|| format!("tasks[{index}]"))?);
            }
            (node_versions, tasks)
        } else {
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
            (node_versions, tasks)
        };
        let body = document.finish(rpc::RebuildTasksRequest {
            project_id,
            request_id: session.request_id.clone(),
            root_task_id,
            graph_version,
            node_versions,
            tasks,
            replace_subgraph,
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

struct TaskPatch {
    name: Option<Option<String>>,
    payload: Option<Vec<u8>>,
    depends_on: Option<Vec<String>>,
    scope: Option<Vec<rpc::Grant>>,
}

impl PatchRebuild {
    pub async fn run(self) -> Result<()> {
        let session = self.project.open()?;
        let bytes = crate::cli::request_file(&self.file, "rebuild patch")?;
        let mut document = JsonFields::parse(&bytes)?;
        let expected_graph_version: Option<u64> = document.optional("expected_graph_version")?;
        let mut updates: BTreeMap<String, TaskPatch> = BTreeMap::new();
        if let Some(entries) = document.optional_object_map("updates").context("updates")? {
            for (key, mut fields) in entries {
                let name = if let Some(raw_name) = fields.take_optional("name") {
                    if raw_name == "null" {
                        Some(None)
                    } else {
                        let value: String = serde_json::from_str(raw_name)
                            .with_context(|| format!("updates.{key}.name"))?;
                        Some(Some(value))
                    }
                } else {
                    None
                };
                let payload = fields
                    .take_optional("payload")
                    .map(|raw| raw.as_bytes().to_vec());
                let depends_on = fields
                    .optional::<Vec<String>>("depends_on")
                    .with_context(|| format!("updates.{key}.depends_on"))?;
                let scope = fields
                    .optional::<Vec<ConfigObject<Grant>>>("scope")
                    .with_context(|| format!("updates.{key}.scope"))?
                    .map(|grants| grants.into_iter().map(|g| g.0.into()).collect());
                let patch = fields
                    .finish(TaskPatch {
                        name,
                        payload,
                        depends_on,
                        scope,
                    })
                    .with_context(|| format!("updates.{key}"))?;
                let target = if key == "root" {
                    self.task_id.clone()
                } else {
                    key
                };
                if updates.insert(target.clone(), patch).is_some() {
                    bail!("duplicate update entry for task {target}");
                }
            }
        }
        let remove: Vec<String> = document.optional("remove")?.unwrap_or_default();
        let mut add = Vec::new();
        if let Some(entries) = document.optional_objects("add").context("add")? {
            for (index, mut fields) in entries.into_iter().enumerate() {
                let id = fields
                    .require("id")
                    .with_context(|| format!("add[{index}]"))?;
                add.push(task(fields, id, false).with_context(|| format!("add[{index}]"))?);
            }
        }
        document.finish(())?;

        let export_req = rpc::ExportTaskRequest {
            project_id: session.project.clone(),
            request_id: uuid::Uuid::new_v4().to_string(),
            task_id: self.task_id.clone(),
        };
        let export_reply = session
            .request(&export_req, |mut client, req| async move {
                client.export_task(req).await
            })
            .await
            .with_context(|| format!("request {:?}", session.request_id))?;
        ensure!(
            export_reply.project_id == session.project && export_reply.root_task_id == self.task_id,
            "unexpected project or task in export"
        );
        let export = TaskExport::try_from(export_reply)?;
        if let Some(expected) = expected_graph_version {
            ensure!(
                export.graph_version == expected,
                "STALE_GRAPH  expected graph_version {expected}, live graph_version is {}",
                export.graph_version
            );
        }

        let exported_ids: HashSet<&str> = export.tasks.iter().map(|t| t.task_id.as_str()).collect();
        for target in updates.keys() {
            ensure!(
                exported_ids.contains(target.as_str()),
                "update target {target} is not in the exported failed subgraph"
            );
        }
        let mut remove_set = HashSet::new();
        for id in &remove {
            let resolved = if id == "root" {
                self.task_id.as_str()
            } else {
                id.as_str()
            };
            ensure!(
                exported_ids.contains(resolved),
                "remove target {id} is not in the exported failed subgraph"
            );
            ensure!(
                !updates.contains_key(resolved),
                "task {resolved} cannot be both updated and removed"
            );
            remove_set.insert(resolved.to_owned());
        }

        let replace_subgraph = !remove_set.is_empty() || !add.is_empty();
        let node_versions: BTreeMap<String, u64> = export
            .tasks
            .iter()
            .map(|t| (t.task_id.clone(), t.node_version))
            .collect();
        let mut tasks = Vec::with_capacity(export.tasks.len() + add.len());
        for detail in export.tasks {
            if remove_set.contains(&detail.task_id) {
                continue;
            }
            let patch = updates.remove(&detail.task_id);
            let mut node = rpc::BatchTask {
                id: detail.task_id,
                name: detail.name,
                payload: Some(detail.payload),
                depends_on: detail.depends_on,
                scope: detail.scope.into_iter().map(Into::into).collect(),
            };
            if let Some(p) = patch {
                if let Some(name) = p.name {
                    node.name = name;
                }
                if let Some(payload) = p.payload {
                    node.payload = Some(payload);
                }
                if let Some(depends_on) = p.depends_on {
                    node.depends_on = depends_on;
                }
                if let Some(scope) = p.scope {
                    node.scope = scope;
                }
            }
            tasks.push(node);
        }
        tasks.extend(add);
        ensure!(
            !tasks.is_empty(),
            "patch-rebuild must leave at least one task in the replacement subgraph"
        );

        let body = rpc::RebuildTasksRequest {
            project_id: session.project.clone(),
            request_id: session.request_id.clone(),
            root_task_id: self.task_id,
            graph_version: export.graph_version,
            node_versions,
            tasks,
            replace_subgraph,
        };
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
