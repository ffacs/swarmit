use crate::cli::connect::{Project, json, text};
use anyhow::{Context, Result, anyhow, bail, ensure};
use clap::{ArgGroup, Args};
use serde_json::json;
use std::{
    fs::File,
    io::{self, Read, Write},
    path::{Path, PathBuf},
};
use swarmit::{
    rpc::{self, TaskState},
    service::MAX_REQUEST_BYTES,
    store::Grant,
};

#[derive(Args)]
#[command(group(ArgGroup::new("data").required(true).args(["payload","payload_file"])))]
pub struct Add {
    /// Inline JSON value, including explicit null.
    #[arg(long, allow_hyphen_values = true)]
    payload: Option<String>,
    /// One UTF-8 JSON value. Use - for stdin. Whitespace is preserved.
    #[arg(long, value_name = "PATH")]
    payload_file: Option<PathBuf>,
    /// Direct prerequisite task ID. Repeat for several tasks.
    #[arg(long, value_name = "ID")]
    depends_on: Vec<String>,
    /// One JSON object with id, access (read or write) and optional paths. Repeat per grant.
    #[arg(long = "grant", value_name = "JSON")]
    grants: Vec<String>,
    #[command(flatten)]
    project: Project,
}

impl Add {
    pub async fn run(self) -> Result<()> {
        let s = self.project.open()?;
        let scope = self
            .grants
            .into_iter()
            .enumerate()
            .map(|(i, value)| {
                let n = i + 1;
                ensure!(
                    value.trim_start().starts_with('{'),
                    "--grant #{n} requires a JSON object"
                );
                serde_json::from_str::<Grant>(&value)
                    .map(Into::into)
                    .map_err(|e| anyhow!("invalid --grant #{n}  {}", text(&e.to_string())))
            })
            .collect::<Result<Vec<rpc::Grant>>>()?;
        // Never parse and re-encode a payload: exact bytes are part of
        // the receipt, including whitespace and integers above 2^53.
        let payload = match (self.payload, self.payload_file) {
            (Some(value), None) => value.into_bytes(),
            (None, Some(path)) => payload_file(&path)?,
            _ => bail!("supply one of --payload and --payload-file"),
        };
        let body = rpc::AddTaskRequest {
            project_id: s.project.clone(),
            request_id: s.request_id.clone(),
            depends_on: self.depends_on,
            scope,
            payload: Some(payload),
        };
        s.invoke(
            &body,
            |mut client, request| async move { client.add_task(request).await },
            |out, reply, machine| {
                ensure!(
                    !reply.task_id.trim().is_empty()
                        && TaskState::try_from(reply.status)? == TaskState::Pending,
                    "invalid creation receipt"
                );
                saved(out, &reply.task_id, TaskState::Pending, machine)
            },
        )
        .await
    }
}

fn payload_file(path: &Path) -> Result<Vec<u8>> {
    let input: Box<dyn Read> = if path == Path::new("-") {
        Box::new(io::stdin().lock())
    } else {
        Box::new(File::open(path).context("cannot open payload file")?)
    };
    let mut bytes = vec![];
    input
        .take(MAX_REQUEST_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .context("cannot read payload")?;
    ensure!(
        bytes.len() <= MAX_REQUEST_BYTES,
        "payload exceeds the {MAX_REQUEST_BYTES} byte gRPC limit"
    );
    Ok(bytes)
}

#[derive(Args)]
pub struct Delete {
    task_id: String,
    /// Reviewed version, required for a failed task.
    #[arg(long)]
    expected_node_version: Option<u64>,
    #[command(flatten)]
    project: Project,
}

impl Delete {
    pub async fn run(self) -> Result<()> {
        let s = self.project.open()?;
        let body = rpc::DeleteTaskRequest {
            project_id: s.project.clone(),
            request_id: s.request_id.clone(),
            task_id: self.task_id,
            expected_node_version: self.expected_node_version,
        };
        s.invoke(
            &body,
            |mut client, request| async move { client.delete_task(request).await },
            |out, reply, machine| {
                ensure!(
                    reply.task_id == body.task_id,
                    "unexpected task in deletion receipt"
                );
                let status = TaskState::try_from(reply.status)?;
                if let Some(refusal) = reply.refusal {
                    ensure!(
                        status == TaskState::Unspecified,
                        "inconsistent deletion receipt"
                    );
                    return refused(out, &reply.task_id, refusal, machine);
                }
                ensure!(status == TaskState::Deleted, "invalid deletion receipt");
                saved(out, &reply.task_id, status, machine)
            },
        )
        .await
    }
}

fn saved(out: &mut dyn Write, id: &str, status: TaskState, machine: bool) -> Result<()> {
    if machine {
        return json(out, json!({"task_id":id,"status":status.as_str_name()}));
    }
    writeln!(out, "{}  {}", text(id), status.as_str_name())?;
    Ok(())
}

// An in-band refusal carries the complete successor list even when that
// list is too large for gRPC trailers. It must still fail the CLI command.
fn refused(out: &mut dyn Write, id: &str, refusal: rpc::Rejection, machine: bool) -> Result<()> {
    let state = refusal
        .task_state
        .map(TaskState::try_from)
        .transpose()?
        .map(|s| s.as_str_name());
    if machine {
        json(
            out,
            json!({
                "task_id":id,
                "refusal":{"code":refusal.code,"task_state":state,
                    "related_task_ids":refusal.related_task_ids},
            }),
        )?;
        out.flush()?;
        bail!("{}  deletion refused for {}", text(&refusal.code), text(id));
    }
    let mut reason = format!("{}  {}", text(&refusal.code), text(id));
    if let Some(state) = state {
        reason.push_str("  ");
        reason.push_str(state);
    }
    if !refusal.related_task_ids.is_empty() {
        reason.push_str("  blocks ");
        for (n, child) in refusal.related_task_ids.iter().enumerate() {
            if n > 0 {
                reason.push_str(", ");
            }
            reason.push_str(&text(child));
        }
    }
    bail!(reason)
}
