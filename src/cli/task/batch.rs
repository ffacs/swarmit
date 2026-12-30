use crate::cli::connect::{Project, json, text};
use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use prost::Message;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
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
pub struct AddBatch {
    /// JSON document containing the tasks. Use - for stdin.
    #[arg(long, value_name = "PATH")]
    file: PathBuf,
    /// Validate DAG structure, dependencies, and artifact grants without writing tasks.
    #[arg(long)]
    dry_run: bool,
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

impl AddBatch {
    pub async fn run(self) -> Result<()> {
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
        if self.dry_run {
            return dry_run_batch(&session, &body).await;
        }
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

fn valid_grant_path(path: &str) -> bool {
    path.split('/').all(|name| {
        !(matches!(name, "" | "." | "..")
            || name.eq_ignore_ascii_case(".git")
            || name.contains(['/', '\\', '\0'])
            || cfg!(windows) && name.contains(':'))
    })
}

async fn dry_run_batch(
    session: &crate::cli::connect::Session,
    body: &rpc::AddTasksRequest,
) -> Result<()> {
    let status = session
        .request(
            &rpc::GetProjectStatusRequest {
                project_id: session.project.clone(),
                request_id: uuid::Uuid::new_v4().to_string(),
                current_only: false,
                since: None,
            },
            |mut client, req| async move { client.get_project_status(req).await },
        )
        .await?;
    let artifacts = session
        .request(
            &rpc::ListArtifactsRequest {
                project_id: session.project.clone(),
                request_id: uuid::Uuid::new_v4().to_string(),
            },
            |mut client, req| async move { client.list_artifacts(req).await },
        )
        .await?;

    let all_existing: HashSet<&str> = status.tasks.iter().map(|t| t.task_id.as_str()).collect();
    let active_existing: HashSet<&str> = status
        .tasks
        .iter()
        .filter(|t| {
            !matches!(
                rpc::TaskState::try_from(t.status),
                Ok(rpc::TaskState::Deleted | rpc::TaskState::Replaced)
            )
        })
        .map(|t| t.task_id.as_str())
        .collect();
    let artifact_kinds: HashMap<&str, rpc::ArtifactKind> = artifacts
        .artifacts
        .iter()
        .filter_map(|a| Some((a.id.as_str(), rpc::ArtifactKind::try_from(a.kind).ok()?)))
        .collect();

    let mut issues: Vec<serde_json::Value> = Vec::new();
    let mut push_issue = |code: &str, location: String, message: String| {
        issues.push(serde_json::json!({
            "code": code,
            "location": location,
            "message": message,
        }));
    };

    if body.tasks.is_empty() {
        push_issue(
            "INVALID_BATCH",
            "tasks".into(),
            "tasks array must not be empty".into(),
        );
    }
    let encoded_bytes = body.encoded_len();
    if encoded_bytes > swarmit::service::MAX_REQUEST_BYTES {
        push_issue(
            "BATCH_TOO_LARGE",
            "tasks".into(),
            format!(
                "encoded request ({encoded_bytes} bytes) exceeds {} byte limit",
                swarmit::service::MAX_REQUEST_BYTES
            ),
        );
    }

    let mut local_indices: HashMap<&str, usize> = HashMap::new();
    for (idx, t) in body.tasks.iter().enumerate() {
        let loc = format!("tasks[{idx}]");
        if t.id.trim().is_empty() {
            push_issue(
                "INVALID_LOCAL_ID",
                format!("{loc}.id"),
                "local task ID must not be blank".into(),
            );
        } else if local_indices.insert(t.id.as_str(), idx).is_some() {
            push_issue(
                "INVALID_LOCAL_ID",
                format!("{loc}.id"),
                "duplicate local task ID in batch".into(),
            );
        } else if all_existing.contains(t.id.as_str()) {
            push_issue(
                "INVALID_LOCAL_ID",
                format!("{loc}.id"),
                "local task ID collides with an existing project task ID".into(),
            );
        }
        if let Some(name) = &t.name
            && (name.trim().is_empty()
                || name.chars().count() > 120
                || name.chars().any(char::is_control))
        {
            push_issue(
                "INVALID_NAME",
                format!("{loc}.name"),
                "name must be nonblank, <= 120 chars, and contain no control characters".into(),
            );
        }
        let mut seen_deps = HashSet::new();
        for (d_idx, dep) in t.depends_on.iter().enumerate() {
            if !seen_deps.insert(dep.as_str()) {
                push_issue(
                    "DUPLICATE_PREREQUISITE",
                    format!("{loc}.depends_on[{d_idx}]"),
                    "duplicate prerequisite".into(),
                );
            }
        }
        for (g_idx, grant) in t.scope.iter().enumerate() {
            let gloc = format!("{loc}.scope[{g_idx}]");
            if grant.id.trim().is_empty() {
                push_issue(
                    "INVALID_SCOPE",
                    gloc,
                    "grant artifact ID must not be blank".into(),
                );
                continue;
            }
            match artifact_kinds.get(grant.id.as_str()) {
                None => push_issue(
                    "INVALID_SCOPE",
                    gloc,
                    "artifact is not registered in this project".into(),
                ),
                Some(kind) => {
                    if *kind == rpc::ArtifactKind::File && !grant.paths.is_empty() {
                        push_issue(
                            "INVALID_SCOPE",
                            format!("{gloc}.paths"),
                            "file artifacts must not specify path prefixes".into(),
                        );
                    } else if grant.paths.iter().any(|p| !valid_grant_path(p)) {
                        push_issue(
                            "INVALID_SCOPE",
                            format!("{gloc}.paths"),
                            "invalid relative path prefix in grant".into(),
                        );
                    }
                }
            }
        }
    }

    // Dependency resolution & cycle detection
    let n = body.tasks.len();
    let mut incoming = vec![0usize; n];
    let mut children = vec![Vec::new(); n];
    for (idx, t) in body.tasks.iter().enumerate() {
        for (d_idx, dep) in t.depends_on.iter().enumerate() {
            if let Some(&parent) = local_indices.get(dep.as_str()) {
                incoming[idx] += 1;
                children[parent].push(idx);
            } else if !active_existing.contains(dep.as_str()) {
                push_issue(
                    "MISSING_PREREQUISITE",
                    format!("tasks[{idx}].depends_on[{d_idx}]"),
                    "prerequisite does not match any local batch ID or active project task".into(),
                );
            }
        }
    }
    let mut ready: Vec<usize> = (0..n).filter(|&i| incoming[i] == 0).collect();
    let mut order = Vec::with_capacity(n);
    while let Some(idx) = ready.pop() {
        order.push(body.tasks[idx].id.clone());
        for &child in &children[idx] {
            incoming[child] -= 1;
            if incoming[child] == 0 {
                ready.push(child);
            }
        }
    }
    if order.len() != n {
        push_issue(
            "CYCLE",
            "tasks".into(),
            "proposed batch contains a dependency cycle".into(),
        );
    }

    let valid = issues.is_empty();
    crate::cli::session::with_stdout(|out| {
        if session.wants_json() {
            return json(
                out,
                serde_json::json!({
                    "dry_run": true,
                    "valid": valid,
                    "graph_version": status.graph_version,
                    "task_count": body.tasks.len(),
                    "encoded_bytes": encoded_bytes,
                    "topological_order": if order.len() == n { Some(order) } else { None },
                    "issues": issues,
                }),
            );
        }
        if valid {
            writeln!(
                out,
                "Dry run valid  tasks {}  graph version {}  {} bytes",
                body.tasks.len(),
                status.graph_version,
                encoded_bytes
            )?;
        } else {
            writeln!(out, "Dry run found {} issue(s):", issues.len())?;
            for issue in &issues {
                writeln!(
                    out,
                    "  {}  {}  {}",
                    issue["code"].as_str().unwrap_or(""),
                    issue["location"].as_str().unwrap_or(""),
                    issue["message"].as_str().unwrap_or("")
                )?;
            }
        }
        Ok(())
    })
}

impl Batch {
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
                timeout_ms: detail.timeout_ms,
                priority: (detail.priority != 0).then_some(detail.priority),
                tags: detail.tags,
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
        timeout_ms: fields.optional("timeout_ms")?,
        priority: fields.optional("priority")?,
        tags: fields.optional::<Vec<String>>("tags")?.unwrap_or_default(),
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
