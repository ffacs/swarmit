use prost::Message;
use std::collections::HashSet;

use super::*;

impl Master {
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
