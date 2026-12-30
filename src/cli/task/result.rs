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
    task_id: String,
    #[command(flatten)]
    pub(super) project: Project,
}

impl Task {
    pub async fn run(self, output: Option<PathBuf>) -> Result<()> {
        let session = self.project.open()?;
        let mut request = GetTaskResultRequest {
            project_id: session.project.clone(),
            task_id: self.task_id,
            request_id: session.request_id.clone(),
            attachment_offset: output.as_ref().map(|_| 0),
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
            let Some(dir) = &output else {
                return show(
                    &mut io::stdout().lock(),
                    &TaskResult::try_from(reply)?,
                    session.json,
                );
            };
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
            // Validate names and IDs across page boundaries before touching disk.
            let attachments = Vec::<Attachment>::try_from(files)?;
            download(&session, dir, &request.task_id, &attachments).await?;
            let mut out = io::stdout().lock();
            if session.json {
                return json(
                    &mut out,
                    serde_json::json!({
                        "task_id": request.task_id, "attachments": attachments
                    }),
                );
            }
            writeln!(
                out,
                "Downloaded {} attachment(s) to {}",
                attachments.len(),
                text(&dir.to_string_lossy())
            )?;
            return Ok(());
        }
    }
}

fn show(out: &mut dyn Write, result: &TaskResult, machine: bool) -> Result<()> {
    if machine {
        out.write_all(&result.encode_json()?)?;
        writeln!(out)?;
        return Ok(());
    }
    writeln!(
        out,
        "{}  delivery {}",
        text(&result.task_id),
        text(&result.delivery_id)
    )?;
    writeln!(
        out,
        "  Outputs   {}",
        text(std::str::from_utf8(&result.outputs)?)
    )?;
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
