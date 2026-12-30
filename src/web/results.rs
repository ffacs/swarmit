use super::*;
use axum::body::Body;
use std::io;

// Keep arbitrary project JSON as text. A browser parsing it as part of
// the response envelope would round large integers and normalize values.
#[derive(Serialize)]
struct Publication {
    task_id: String,
    delivery_id: String,
    outputs_json: String,
    integrated_revision: Option<String>,
    artifacts: Vec<store::PublishedArtifact>,
}

#[derive(Serialize)]
struct Files {
    task_id: String,
    attachments: Vec<store::Attachment>,
    has_more: bool,
}

impl Session {
    pub(super) async fn result(self, task: String) -> Result<Response, Error> {
        self.execute(move |store, call| {
            let result = store.task_publication(call, &task)?;
            Ok(Publication {
                task_id: result.task_id,
                delivery_id: result.delivery_id,
                outputs_json: String::from_utf8(result.outputs)
                    .map_err(|_| store::Error::InconsistentStorage)?,
                integrated_revision: result.integrated_revision,
                artifacts: result.artifacts,
            })
        })
        .await
    }

    pub(super) async fn files(self, task_id: String, offset: u32) -> Result<Response, Error> {
        let mut page = Files {
            task_id,
            attachments: Vec::new(),
            has_more: false,
        };
        // Reserve the full envelope including the longer 'false' spelling.
        let mut remaining = self.limit
            - wire::encode(
                &Reply {
                    caller_id: None,
                    role: "admin",
                    result: &page,
                },
                self.limit,
            )?
            .len();
        self.execute(move |store, call| {
            page.has_more = store.task_attachments(call, &page.task_id, offset.into(), |file| {
                if page.attachments.len() == 50 {
                    return false;
                }
                let comma = usize::from(!page.attachments.is_empty());
                let size =
                    wire::encode(&file, remaining).map_or(usize::MAX, |bytes| bytes.len() + comma);
                if size > remaining && !page.attachments.is_empty() {
                    return false;
                }
                // An oversized first descriptor must produce the regular
                // response-limit error, never an empty page with a next page.
                remaining = remaining.saturating_sub(size);
                page.attachments.push(file);
                true
            })?;
            Ok(page)
        })
        .await
    }

    pub(super) async fn download(
        self,
        task_id: String,
        attachment_id: String,
    ) -> Result<Response, Error> {
        let Self {
            auth, slot, limit, ..
        } = self;
        let download = auth
            .execute(move |s, c| s.download_task_attachment(c, &task_id, &attachment_id))
            .await?;
        auth.check()?;
        let stream = futures_util::stream::try_unfold(
            (Some(download.reader(limit)), auth, slot),
            |(reader, auth, slot)| async move {
                let Some(reader) = reader else {
                    return Ok::<_, io::Error>(None);
                };
                auth.check().map_err(io::Error::other)?;
                // Hold the permit even if the request is cancelled during disk I/O.
                let (result, slot) = tokio::task::spawn_blocking(move || (reader.next(), slot))
                    .await
                    .map_err(io::Error::other)?;
                let (data, next) = result.map_err(io::Error::other)?;
                auth.check().map_err(io::Error::other)?;
                Ok((!data.is_empty()).then_some((Bytes::from(data), (next, auth, slot))))
            },
        );
        Ok((
            [
                (header::CONTENT_TYPE, "application/octet-stream"),
                (header::CONTENT_DISPOSITION, "attachment"),
            ],
            Body::from_stream(stream),
        )
            .into_response())
    }
}
