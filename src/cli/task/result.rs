use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use sha2::{Digest, Sha256};
use swarmit::{
    rpc::{AttachmentList, DownloadTaskAttachmentRequest, GetTaskResultRequest},
    store::{Attachment, TaskResult},
};
use tokio::time::timeout;

use crate::cli::connect::{Project, Session, diagnostic, json, text};

#[derive(Args)]
pub struct Task {
    #[arg(value_name = "ID")]
    pub(super) task_id: String,
    #[command(flatten)]
    pub(super) project: Project,
}

#[derive(Args)]
pub struct ResultArgs {
    #[command(flatten)]
    pub(super) task: Task,
    /// Truncate inline outputs larger than this many bytes into an outputs_preview field.
    #[arg(long, value_name = "BYTES")]
    pub(super) max_output_bytes: Option<usize>,
}

#[derive(Args)]
pub struct ResultsBatchArgs {
    /// One or more completed task IDs to inspect in a single call.
    #[arg(value_name = "ID", required = true)]
    pub(super) task_ids: Vec<String>,
    /// Truncate inline outputs larger than this many bytes into an outputs_preview field.
    #[arg(long, value_name = "BYTES")]
    pub(super) max_output_bytes: Option<usize>,
    #[command(flatten)]
    pub(super) project: Project,
}

#[derive(Args)]
pub struct ReadAttachment {
    /// Completed task ID.
    #[arg(value_name = "TASK_ID")]
    pub(super) task_id: String,
    /// Attachment name or attachment ID.
    #[arg(value_name = "ATTACHMENT")]
    pub(super) attachment: String,
    /// Maximum UTF-8 preview bytes to return (default 65536, max 1048576).
    #[arg(
        long,
        value_name = "BYTES",
        default_value_t = 65_536,
        value_parser = clap::value_parser!(u32).range(1..=1_048_576)
    )]
    pub(super) max_bytes: u32,
    #[command(flatten)]
    pub(super) project: Project,
}

impl ResultArgs {
    pub async fn run(self) -> Result<()> {
        let session = self.task.project.open()?;
        let result = fetch_result(&session, &self.task.task_id, &session.request_id).await?;
        crate::cli::session::with_stdout(|out| {
            show_result(out, &result, self.max_output_bytes, session.json)
        })
    }
}

impl ResultsBatchArgs {
    pub async fn run(self) -> Result<()> {
        let session = self.project.open()?;
        let mut entries = Vec::with_capacity(self.task_ids.len());
        for task_id in &self.task_ids {
            let req_id = uuid::Uuid::new_v4().to_string();
            let outcome = fetch_result(&session, task_id, &req_id).await;
            entries.push((task_id.clone(), outcome));
        }
        crate::cli::session::with_stdout(|out| {
            if session.json {
                out.write_all(b"{\"results\":[")?;
                for (idx, (task_id, outcome)) in entries.iter().enumerate() {
                    if idx > 0 {
                        out.write_all(b",")?;
                    }
                    match outcome {
                        Ok(result) => {
                            let encoded = encode_result_json(result, self.max_output_bytes)?;
                            write!(
                                out,
                                "{{\"task_id\":{},\"ok\":true,\"result\":",
                                serde_json::to_string(task_id)?
                            )?;
                            out.write_all(&encoded)?;
                            out.write_all(b"}")?;
                        }
                        Err(error) => {
                            let err_val = crate::cli::connect::format_json_error(error);
                            serde_json::to_writer(
                                &mut *out,
                                &serde_json::json!({
                                    "task_id": task_id,
                                    "ok": false,
                                    "error": err_val["error"],
                                }),
                            )?;
                        }
                    }
                }
                out.write_all(b"]}\n")?;
                return Ok(());
            }
            for (task_id, outcome) in &entries {
                match outcome {
                    Ok(result) => show_result(out, result, self.max_output_bytes, false)?,
                    Err(error) => {
                        writeln!(
                            out,
                            "{}  ERROR  {}",
                            text(task_id),
                            text(&format!("{error:#}"))
                        )?;
                    }
                }
            }
            Ok(())
        })
    }
}

impl ReadAttachment {
    pub async fn run(self) -> Result<()> {
        let session = self.project.open()?;
        let attachments = fetch_attachments(&session, &self.task_id, &session.request_id).await?;
        let target = attachments
            .iter()
            .find(|a| a.attachment_id == self.attachment)
            .or_else(|| attachments.iter().find(|a| a.name == self.attachment))
            .with_context(|| {
                format!(
                    "UNAVAILABLE_ATTACHMENT  attachment {} not found on task {}",
                    text(&self.attachment),
                    text(&self.task_id)
                )
            })?;
        let preview =
            receive_preview(&session, &self.task_id, target, self.max_bytes as usize).await?;
        crate::cli::session::with_stdout(|out| {
            if session.json {
                return json(
                    out,
                    serde_json::json!({
                        "task_id": self.task_id,
                        "attachment": target,
                        "encoding": preview.encoding,
                        "truncated": preview.truncated,
                        "bytes_returned": preview.bytes_returned,
                        "content": preview.content,
                    }),
                );
            }
            if let Some(content) = preview.content {
                out.write_all(content.as_bytes())?;
                if !content.ends_with('\n') {
                    writeln!(out)?;
                }
                if preview.truncated {
                    writeln!(
                        out,
                        "[truncated: returned {} of {} bytes]",
                        preview.bytes_returned, target.size_bytes
                    )?;
                }
            } else {
                writeln!(
                    out,
                    "Binary attachment {} ({} bytes, SHA-256 {}); use `swarmit task download` to save locally.",
                    text(&target.name),
                    target.size_bytes,
                    target.sha256
                )?;
            }
            Ok(())
        })
    }
}

pub(super) async fn fetch_result(
    session: &Session,
    task_id: &str,
    request_id: &str,
) -> Result<TaskResult> {
    let request = GetTaskResultRequest {
        project_id: session.project.clone(),
        task_id: task_id.to_owned(),
        request_id: request_id.to_owned(),
        attachment_offset: None,
    };
    let reply = session
        .request(&request, |mut client, req| async move {
            client.get_task_result(req).await
        })
        .await
        .with_context(|| format!("request {:?}", request.request_id))?;
    ensure!(
        reply.task_id == request.task_id,
        "unexpected task in response"
    );
    let has_more = reply.has_more_attachments;
    let mut result = TaskResult::try_from(reply)?;
    if has_more {
        let mut offset = result.attachments.len() as u64;
        let mut extra = AttachmentList::default();
        loop {
            let page_req = GetTaskResultRequest {
                project_id: session.project.clone(),
                task_id: task_id.to_owned(),
                request_id: uuid::Uuid::new_v4().to_string(),
                attachment_offset: Some(offset),
            };
            let page = session
                .request(&page_req, |mut client, req| async move {
                    client.get_task_result(req).await
                })
                .await
                .with_context(|| format!("request {:?}", page_req.request_id))?;
            ensure!(page.task_id == task_id, "unexpected task in response");
            ensure!(
                !page.has_more_attachments || !page.attachments.is_empty(),
                "empty attachment page"
            );
            offset += page.attachments.len() as u64;
            let more = page.has_more_attachments;
            extra.attachments.extend(page.attachments);
            if !more {
                break;
            }
        }
        result
            .attachments
            .extend(Vec::<Attachment>::try_from(extra)?);
    }
    Ok(result)
}

async fn fetch_attachments(
    session: &Session,
    task_id: &str,
    first_request_id: &str,
) -> Result<Vec<Attachment>> {
    let mut request = GetTaskResultRequest {
        project_id: session.project.clone(),
        task_id: task_id.to_owned(),
        request_id: first_request_id.to_owned(),
        attachment_offset: Some(0),
    };
    let mut files = AttachmentList::default();
    loop {
        let reply = session
            .request(&request, |mut client, req| async move {
                client.get_task_result(req).await
            })
            .await
            .with_context(|| format!("request {:?}", request.request_id))?;
        ensure!(
            reply.task_id == request.task_id,
            "unexpected task in response"
        );
        ensure!(
            !reply.has_more_attachments || !reply.attachments.is_empty(),
            "empty attachment page"
        );
        files.attachments.extend(reply.attachments);
        if reply.has_more_attachments {
            request.attachment_offset = Some(files.attachments.len() as u64);
            request.request_id = uuid::Uuid::new_v4().to_string();
            continue;
        }
        return Ok(Vec::<Attachment>::try_from(files)?);
    }
}

impl Task {
    pub async fn run(self, output: Option<PathBuf>) -> Result<()> {
        let session = self.project.open()?;
        let Some(dir) = output else {
            let result = fetch_result(&session, &self.task_id, &session.request_id).await?;
            return crate::cli::session::with_stdout(|out| {
                show_result(out, &result, None, session.json)
            });
        };
        let attachments = fetch_attachments(&session, &self.task_id, &session.request_id).await?;
        download(&session, &dir, &self.task_id, &attachments).await?;
        crate::cli::session::with_stdout(|out| {
            if session.json {
                return json(
                    out,
                    serde_json::json!({
                        "task_id": self.task_id, "attachments": attachments
                    }),
                );
            }
            writeln!(
                out,
                "Downloaded {} attachment(s) to {}",
                attachments.len(),
                text(&dir.to_string_lossy())
            )?;
            Ok(())
        })
    }
}

fn utf8_prefix(bytes: &[u8], max_bytes: usize) -> &str {
    let end = bytes.len().min(max_bytes);
    match std::str::from_utf8(&bytes[..end]) {
        Ok(s) => s,
        Err(err) => {
            let valid = err.valid_up_to();
            std::str::from_utf8(&bytes[..valid]).unwrap_or("")
        }
    }
}

pub(super) fn encode_result_json(
    result: &TaskResult,
    max_output_bytes: Option<usize>,
) -> Result<Vec<u8>> {
    if let Some(limit) = max_output_bytes
        && result.outputs.len() > limit
    {
        let preview = utf8_prefix(&result.outputs, limit);
        return Ok(serde_json::to_vec(&serde_json::json!({
            "task_id": result.task_id,
            "delivery_id": result.delivery_id,
            "outputs_truncated": true,
            "outputs_total_bytes": result.outputs.len(),
            "outputs_preview": preview,
            "attachments": result.attachments,
            "integrated_revision": result.integrated_revision,
            "artifacts": result.artifacts,
        }))?);
    }
    Ok(result.encode_json()?)
}

fn show_result(
    out: &mut dyn Write,
    result: &TaskResult,
    max_output_bytes: Option<usize>,
    machine: bool,
) -> Result<()> {
    if machine {
        out.write_all(&encode_result_json(result, max_output_bytes)?)?;
        writeln!(out)?;
        return Ok(());
    }
    writeln!(
        out,
        "{}  delivery {}",
        text(&result.task_id),
        text(&result.delivery_id)
    )?;
    if let Some(limit) = max_output_bytes
        && result.outputs.len() > limit
    {
        writeln!(
            out,
            "  Outputs   {}... [truncated: {} of {} bytes]",
            text(utf8_prefix(&result.outputs, limit)),
            utf8_prefix(&result.outputs, limit).len(),
            result.outputs.len()
        )?;
    } else {
        writeln!(
            out,
            "  Outputs   {}",
            text(std::str::from_utf8(&result.outputs)?)
        )?;
    }
    if let Some(revision) = &result.integrated_revision {
        writeln!(out, "  Snapshot  {}", text(revision))?;
    }
    for file in &result.attachments {
        writeln!(
            out,
            "  File      {}  {} bytes  SHA-256 {}  {}",
            text(&file.name),
            file.size_bytes,
            file.sha256,
            text(&file.attachment_id)
        )?;
    }
    for item in &result.artifacts {
        writeln!(
            out,
            "  Artifact  {}  {} -> {}  {}",
            text(&item.id),
            text(item.base_revision.as_deref().unwrap_or("none")),
            text(&item.result_revision),
            text(&item.paths.join(", "))
        )?;
    }
    Ok(())
}

struct AttachmentPreview {
    encoding: &'static str,
    truncated: bool,
    bytes_returned: usize,
    content: Option<String>,
}

async fn receive_preview(
    session: &Session,
    task: &str,
    expected: &Attachment,
    max_bytes: usize,
) -> Result<AttachmentPreview> {
    const IDLE: Duration = Duration::from_secs(60);
    let request = DownloadTaskAttachmentRequest {
        project_id: session.project.clone(),
        request_id: uuid::Uuid::new_v4().to_string(),
        task_id: task.to_owned(),
        attachment_id: expected.attachment_id.clone(),
    };
    let mut stream = timeout(
        IDLE,
        session.client.stream().download_task_attachment(request),
    )
    .await
    .context("download timed out")?
    .map_err(diagnostic)?
    .into_inner();
    let mut remaining = expected.size_bytes;
    let mut hash = Sha256::new();
    let mut buf = Vec::with_capacity(
        usize::try_from(expected.size_bytes)
            .unwrap_or(max_bytes)
            .min(max_bytes),
    );
    while let Some(chunk) = timeout(IDLE, stream.message())
        .await
        .context("download timed out")?
        .map_err(diagnostic)?
    {
        let n = chunk.data.len() as u64;
        ensure!(n != 0 && n <= remaining, "invalid attachment length");
        hash.update(&chunk.data);
        if buf.len() < max_bytes {
            let take = (max_bytes - buf.len()).min(chunk.data.len());
            buf.extend_from_slice(&chunk.data[..take]);
        }
        remaining -= n;
    }
    ensure!(
        remaining == 0 && expected.matches_sha256(&hash.finalize()),
        "attachment size or SHA-256 mismatch"
    );

    let truncated_by_size = (buf.len() as u64) < expected.size_bytes;
    if buf.contains(&0) {
        return Ok(AttachmentPreview {
            encoding: "binary",
            truncated: expected.size_bytes > 0,
            bytes_returned: 0,
            content: None,
        });
    }
    match std::str::from_utf8(&buf) {
        Ok(text_str) => Ok(AttachmentPreview {
            encoding: "utf-8",
            truncated: truncated_by_size,
            bytes_returned: text_str.len(),
            content: Some(text_str.to_owned()),
        }),
        Err(err) if truncated_by_size && err.error_len().is_none() => {
            let valid = err.valid_up_to();
            let text_str = std::str::from_utf8(&buf[..valid]).expect("valid prefix");
            Ok(AttachmentPreview {
                encoding: "utf-8",
                truncated: true,
                bytes_returned: text_str.len(),
                content: Some(text_str.to_owned()),
            })
        }
        Err(_) => Ok(AttachmentPreview {
            encoding: "binary",
            truncated: expected.size_bytes > 0,
            bytes_returned: 0,
            content: None,
        }),
    }
}

async fn download(
    session: &Session,
    dir: &Path,
    task: &str,
    attachments: &[Attachment],
) -> Result<()> {
    fs::create_dir_all(dir).context("cannot create output directory")?;
    // Descriptors were validated before joining a single path component.
    // symlink_metadata also sees dangling symlinks at the destination.
    for file in attachments {
        ensure!(
            !cfg!(windows) || !file.name.contains(':'),
            "invalid Windows filename"
        );
        match fs::symlink_metadata(dir.join(&file.name)) {
            Ok(_) => bail!("refusing to overwrite {}", text(&file.name)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
    }
    // Verify the whole batch before publishing any file. Close each handle
    // as it finishes, and still refuse a destination created during transfer.
    let mut staged = Vec::new();
    for file in attachments {
        let mut temp = tempfile::NamedTempFile::new_in(dir)?;
        receive(session, task, file, temp.as_file_mut())
            .await
            .with_context(|| format!("cannot download {}", text(&file.name)))?;
        staged.push((temp.into_temp_path(), &file.name));
    }
    for (temp, name) in staged {
        temp.persist_noclobber(dir.join(name))
            .map_err(|e| e.error)
            .with_context(|| format!("cannot save {} without overwriting", text(name)))?;
    }
    Ok(())
}

async fn receive(
    session: &Session,
    task: &str,
    expected: &Attachment,
    file: &mut fs::File,
) -> Result<()> {
    const IDLE: Duration = Duration::from_secs(60);
    let request = DownloadTaskAttachmentRequest {
        project_id: session.project.clone(),
        request_id: uuid::Uuid::new_v4().to_string(),
        task_id: task.to_owned(),
        attachment_id: expected.attachment_id.clone(),
    };
    let mut stream = timeout(
        IDLE,
        session.client.stream().download_task_attachment(request),
    )
    .await
    .context("download timed out")?
    .map_err(diagnostic)?
    .into_inner();
    let mut remaining = expected.size_bytes;
    let mut hash = Sha256::new();
    while let Some(chunk) = timeout(IDLE, stream.message())
        .await
        .context("download timed out")?
        .map_err(diagnostic)?
    {
        let n = chunk.data.len() as u64;
        ensure!(n != 0 && n <= remaining, "invalid attachment length");
        file.write_all(&chunk.data)?;
        hash.update(&chunk.data);
        remaining -= n;
    }
    ensure!(
        remaining == 0 && expected.matches_sha256(&hash.finalize()),
        "attachment size or SHA-256 mismatch"
    );
    file.flush()?;
    Ok(())
}
