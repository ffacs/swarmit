use prost::Message;
use std::collections::HashSet;

use super::*;

impl Master {
    pub async fn trigger_maintenance(
        &self,
        request: Request<rpc::TriggerMaintenanceRequest>,
    ) -> Result<Response<rpc::TriggerMaintenanceResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let triggered = match self.maintenance_triggers.get(&body.project_id) {
            Some(notify) => {
                notify.notify_one();
                true
            }
            None => false,
        };
        auth.check()?;
        Ok(Response::new(rpc::TriggerMaintenanceResponse {
            project_id: body.project_id,
            triggered,
        }))
    }

    pub async fn list_projects(
        &self,
        request: Request<rpc::ListProjectsRequest>,
    ) -> Result<Response<rpc::ListProjectsResponse>, Status> {
        let key = credential(&request)?;
        let body = request.into_inner();
        if body.request_id.trim().is_empty() {
            return Err(Status::invalid_argument("missing request ID"));
        }
        let projects = self
            .gateway
            .authority
            .projects_for(&key)?
            .into_iter()
            .map(|(project_id, roles)| rpc::ProjectAccess {
                project_id,
                roles: roles.into_iter().map(str::to_owned).collect(),
            })
            .collect();
        Ok(Response::new(rpc::ListProjectsResponse { projects }))
    }

    pub async fn register_artifact(
        &self,
        request: Request<rpc::RegisterArtifactRequest>,
    ) -> Result<Response<rpc::RegisterArtifactResponse>, Status> {
        const MAX_INLINE_ARTIFACT_BYTES: usize = 16 * 1024 * 1024;
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let artifact_id = body.artifact_id.clone();
        if artifact_id.trim().is_empty() || artifact_id.contains('\0') {
            return Err(Status::invalid_argument("invalid artifact_id"));
        }
        let kind = match rpc::ArtifactKind::try_from(body.kind) {
            Ok(rpc::ArtifactKind::File) => store::ArtifactKind::File,
            Ok(rpc::ArtifactKind::Git) => store::ArtifactKind::Git,
            _ => {
                return Err(Status::invalid_argument(
                    "artifact kind must be FILE or GIT",
                ));
            }
        };
        if let Some(bytes) = &body.initial_bytes {
            if kind != store::ArtifactKind::File {
                return Err(Status::invalid_argument(
                    "initial_bytes is only supported for FILE artifacts",
                ));
            }
            if bytes.len() > MAX_INLINE_ARTIFACT_BYTES {
                return Err(Status::invalid_argument(format!(
                    "initial_bytes exceeds {MAX_INLINE_ARTIFACT_BYTES} byte limit"
                )));
            }
        }
        let shared = auth.execute(|s, _| Ok(s.shared_storage())).await?;
        let seed = match (kind, body.initial_bytes) {
            (store::ArtifactKind::File, None) => store::Artifact {
                id: artifact_id,
                kind,
                revision: None,
                uri: None,
            },
            (store::ArtifactKind::File, Some(bytes)) => {
                let shared = shared.ok_or_else(|| {
                    Status::failed_precondition(
                        "shared storage must be configured to import initial_bytes",
                    )
                })?;
                let slot = self
                    .uploads
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| Status::unavailable("artifact registration busy"))?;
                let project = body.project_id.clone();
                let id = artifact_id.clone();
                let cancel = self.shutdown.child_token();
                tokio::task::spawn_blocking(move || {
                    let _slot = slot;
                    shared.import_file_bytes(&project, &id, &bytes, &cancel)
                })
                .await
                .map_err(|_| Status::unavailable("artifact import interrupted"))?
                .map_err(map_artifact_inspect_error)?
            }
            (store::ArtifactKind::Git, None) => {
                let shared = shared.ok_or_else(|| {
                    Status::failed_precondition(
                        "shared storage must be configured to register Git artifacts",
                    )
                })?;
                let slot = self
                    .uploads
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| Status::unavailable("artifact registration busy"))?;
                let project = body.project_id.clone();
                let id = artifact_id.clone();
                let cancel = self.shutdown.child_token();
                tokio::task::spawn_blocking(move || {
                    let _slot = slot;
                    shared.import_git(&project, &id, None, &cancel)
                })
                .await
                .map_err(|_| Status::unavailable("artifact import interrupted"))?
                .map_err(map_artifact_inspect_error)?
            }
            (store::ArtifactKind::Git, Some(_)) => unreachable!(),
        };
        let registered = auth
            .execute(move |s, c| s.register_artifact(c, &seed))
            .await?;
        auth.check()?;
        Ok(Response::new(rpc::RegisterArtifactResponse {
            project_id: registered.project_id,
            artifact: Some(rpc::ArtifactSummary {
                id: registered.artifact.id,
                kind: match registered.artifact.kind {
                    store::ArtifactKind::File => rpc::ArtifactKind::File,
                    store::ArtifactKind::Git => rpc::ArtifactKind::Git,
                }
                .into(),
                revision: registered.artifact.revision,
            }),
            created: registered.created,
        }))
    }

    pub async fn get_task_result(
        &self,
        request: Request<rpc::GetTaskResultRequest>,
    ) -> Result<Response<rpc::GetTaskResultResponse>, Status> {
        let peer_limit = transport::receive_limit(request.metadata());
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        if let Some(offset) = body.attachment_offset {
            if offset > i64::MAX as u64 {
                return Err(Status::invalid_argument("invalid attachment offset"));
            }
            let limit = self.response_limit.min(peer_limit?);
            let page = auth
                .execute(move |s, c| {
                    let mut page = rpc::GetTaskResultResponse {
                        task_id: body.task_id,
                        has_more_attachments: true,
                        ..Default::default()
                    };
                    let mut size = page.encoded_len();
                    page.has_more_attachments =
                        s.task_attachments(c, &page.task_id, offset, |file| {
                            let file = file.into();
                            size += prost::encoding::message::encoded_len(4, &file);
                            if size > limit {
                                return false;
                            }
                            page.attachments.push(file);
                            true
                        })?;
                    Ok(page)
                })
                .await?;
            auth.check()?;
            if page.has_more_attachments && page.attachments.is_empty() {
                return Err(Status::resource_exhausted(
                    "attachment descriptor exceeds response limit",
                ));
            }
            return Ok(Response::new(page));
        }
        let result = auth
            .execute(move |s, c| s.get_task_result(c, &body.task_id))
            .await?;
        let reply = rpc::GetTaskResultResponse {
            task_id: result.task_id,
            delivery_id: result.delivery_id,
            outputs: result.outputs,
            integrated_revision: result.integrated_revision,
            has_more_attachments: false,
            attachments: result.attachments.into_iter().map(Into::into).collect(),
            artifacts: result
                .artifacts
                .into_iter()
                .map(|a| rpc::PublishedArtifact {
                    id: a.id,
                    base_revision: a.base_revision,
                    result_revision: a.result_revision,
                    paths: a.paths,
                })
                .collect(),
        };
        auth.check()?;
        Ok(Response::new(reply))
    }

    pub async fn read_artifact_file(
        &self,
        request: Request<rpc::ReadArtifactFileRequest>,
    ) -> Result<Response<rpc::ReadArtifactFileResponse>, Status> {
        const DEFAULT_MAX_BYTES: u32 = 65_536;
        const HARD_MAX_BYTES: u32 = 1_048_576;
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let max_bytes = body.max_bytes.unwrap_or(DEFAULT_MAX_BYTES);
        if max_bytes == 0 || max_bytes > HARD_MAX_BYTES {
            return Err(Status::invalid_argument(format!(
                "max_bytes must be between 1 and {HARD_MAX_BYTES}"
            )));
        }
        let artifact_id = body.artifact_id.clone();
        let req_rev = body.revision.clone();
        let loc = auth
            .execute(move |s, c| s.inspect_artifact(c, &artifact_id, req_rev.as_deref()))
            .await?;
        let slot = self
            .reads
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::unavailable("artifact reads busy"))?;
        let project = body.project_id.clone();
        let artifact_id = body.artifact_id.clone();
        let path = body.path.clone();
        let kind = loc.kind;
        let revision = loc.revision.clone();
        let uri = loc.uri;
        let shared = loc.shared;
        let cancel = self.shutdown.child_token();
        let preview = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            match kind {
                store::ArtifactKind::File => {
                    if path.is_some() {
                        return Err(crate::artifact::Error::InvalidScope);
                    }
                    shared.read_file_preview(
                        &project,
                        &artifact_id,
                        &revision,
                        &uri,
                        max_bytes as usize,
                        &cancel,
                    )
                }
                store::ArtifactKind::Git => {
                    let rel = path
                        .as_deref()
                        .ok_or(crate::artifact::Error::InvalidScope)?;
                    shared.read_git_file(
                        &project,
                        &artifact_id,
                        &revision,
                        &uri,
                        rel,
                        max_bytes as usize,
                        &cancel,
                    )
                }
            }
        })
        .await
        .map_err(|_| Status::unavailable("artifact read interrupted"))?
        .map_err(map_artifact_inspect_error)?;
        auth.check()?;
        Ok(Response::new(rpc::ReadArtifactFileResponse {
            project_id: body.project_id,
            artifact_id: body.artifact_id,
            kind: match kind {
                store::ArtifactKind::File => rpc::ArtifactKind::File,
                store::ArtifactKind::Git => rpc::ArtifactKind::Git,
            }
            .into(),
            revision: loc.revision,
            path: body.path,
            total_bytes: preview.total_bytes,
            truncated: preview.truncated,
            encoding: preview.encoding.into(),
            content: preview.content,
        }))
    }

    pub async fn get_artifact_diff(
        &self,
        request: Request<rpc::GetArtifactDiffRequest>,
    ) -> Result<Response<rpc::GetArtifactDiffResponse>, Status> {
        const DEFAULT_MAX_BYTES: u32 = 131_072;
        const HARD_MAX_BYTES: u32 = 1_048_576;
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let max_bytes = body.max_bytes.unwrap_or(DEFAULT_MAX_BYTES);
        if max_bytes == 0 || max_bytes > HARD_MAX_BYTES {
            return Err(Status::invalid_argument(format!(
                "max_bytes must be between 1 and {HARD_MAX_BYTES}"
            )));
        }
        let artifact_id = body.artifact_id.clone();
        let target_req = body.target_revision.clone();
        let loc = auth
            .execute(move |s, c| s.inspect_artifact(c, &artifact_id, target_req.as_deref()))
            .await?;
        if loc.kind != store::ArtifactKind::Git {
            return Err(Status::failed_precondition(
                "GetArtifactDiff is only supported for Git artifacts",
            ));
        }
        let slot = self
            .reads
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::unavailable("artifact reads busy"))?;
        let project = body.project_id.clone();
        let artifact_id = body.artifact_id.clone();
        let base_rev = body.base_revision.clone();
        let target_rev = loc.revision.clone();
        let paths = body.paths.clone();
        let uri = loc.uri;
        let shared = loc.shared;
        let cancel = self.shutdown.child_token();
        let diff = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            shared.diff_git_revisions(
                &project,
                &artifact_id,
                &uri,
                base_rev.as_deref(),
                &target_rev,
                &paths,
                max_bytes as usize,
                &cancel,
            )
        })
        .await
        .map_err(|_| Status::unavailable("artifact diff interrupted"))?
        .map_err(map_artifact_inspect_error)?;
        auth.check()?;
        Ok(Response::new(rpc::GetArtifactDiffResponse {
            project_id: body.project_id,
            artifact_id: body.artifact_id,
            base_revision: body.base_revision,
            target_revision: loc.revision,
            changed_paths: diff.changed_paths,
            diff: diff.diff,
            truncated: diff.truncated,
        }))
    }
}

fn map_artifact_inspect_error(err: crate::artifact::Error) -> Status {
    use crate::artifact::Error as AE;
    match err {
        AE::InvalidScope => Status::invalid_argument("invalid artifact path or scope"),
        AE::InvalidRevision | AE::InvalidFile | AE::InvalidTree => {
            Status::invalid_argument(err.to_string())
        }
        AE::MissingRevision => Status::not_found(err.to_string()),
        AE::Cancelled => Status::cancelled(err.to_string()),
        other => {
            tracing::error!(%other, "artifact inspection failed");
            Status::unavailable("artifact storage temporarily unavailable")
        }
    }
}

impl TryFrom<rpc::AttachmentList> for Vec<store::Attachment> {
    type Error = Status;

    fn try_from(list: rpc::AttachmentList) -> Result<Self, Status> {
        decode_attachments(list.attachments, &mut HashSet::new())
    }
}

// Names are unique within a producer. Attachment IDs are unique across all
// producers in an assignment, and across the files of a single result.
pub(crate) fn decode_attachments(
    list: Vec<rpc::Attachment>,
    ids: &mut HashSet<String>,
) -> Result<Vec<store::Attachment>, Status> {
    let mut names = HashSet::new();
    list.into_iter()
        .map(|a| {
            if a.attachment_id.trim().is_empty()
                || !ids.insert(a.attachment_id.clone())
                || !store::valid_attachment_name(&a.name)
                || !names.insert(a.name.clone())
                || a.sha256.len() != 64
                || !a.sha256.bytes().all(|b| b.is_ascii_hexdigit())
                || a.size_bytes > i64::MAX as u64
            {
                return Err(Status::data_loss("invalid attachment descriptor"));
            }
            Ok(store::Attachment {
                attachment_id: a.attachment_id,
                name: a.name,
                size_bytes: a.size_bytes,
                sha256: a.sha256.to_ascii_lowercase(),
            })
        })
        .collect()
}

impl TryFrom<rpc::GetTaskResultResponse> for store::TaskResult {
    type Error = Status;

    fn try_from(reply: rpc::GetTaskResultResponse) -> Result<Self, Status> {
        if reply.has_more_attachments
            || reply.task_id.trim().is_empty()
            || reply.delivery_id.trim().is_empty()
            || !crate::json::valid(&reply.outputs)
        {
            return Err(Status::data_loss("invalid task result"));
        }
        let attachments = decode_attachments(reply.attachments, &mut HashSet::new())?;
        let artifacts = reply
            .artifacts
            .into_iter()
            .map(|a| store::PublishedArtifact {
                id: a.id,
                base_revision: a.base_revision,
                result_revision: a.result_revision,
                paths: a.paths,
            })
            .collect();
        Ok(Self {
            task_id: reply.task_id,
            delivery_id: reply.delivery_id,
            outputs: reply.outputs,
            attachments,
            integrated_revision: reply.integrated_revision,
            artifacts,
        })
    }
}
