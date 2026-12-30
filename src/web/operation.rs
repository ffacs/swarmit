//! Keep the browser's operation names and receipt fingerprints aligned
//! with the protobuf service, including expected task versions.
use super::*;

#[derive(Deserialize)]
#[serde(tag = "method", deny_unknown_fields)]
pub(super) enum Operation {
    GetProjectStatus {
        #[serde(default)]
        updates: bool,
        #[serde(default)]
        current_only: bool,
        since: Option<String>,
    },
    GetProjectHistory {
        #[serde(default)]
        page: u32,
        #[serde(default)]
        query: String,
    },
    GetProjectMetrics {},
    GetProjectActivity {
        #[serde(default)]
        details: bool,
    },
    GetProjectTimeline {},
    GetTask {
        task_id: String,
    },
    GetTaskResult {
        task_id: String,
    },
    ListTaskAttachments {
        task_id: String,
        #[serde(default)]
        offset: u32,
    },
    DownloadTaskAttachment {
        task_id: String,
        attachment_id: String,
    },
    GetTaskHistory {
        task_id: String,
    },
    AddTask {
        name: Option<String>,
        depends_on: Vec<String>,
        // Transport the editor's text verbatim, including whitespace
        // and numbers beyond JavaScript's safe integer range.
        payload_json: String,
        #[serde(default, deserialize_with = "task_scope")]
        scope: Vec<store::Grant>,
    },
    ListFailedTasks {},
    DeleteTask {
        task_id: String,
        #[serde(default, deserialize_with = "optional_version")]
        expected_node_version: Option<Version>,
    },
}

#[derive(Serialize)]
struct FailureList {
    tasks: Vec<store::FailedTask>,
}

impl Operation {
    pub(super) fn role(&self) -> Role {
        match self {
            Self::GetProjectStatus { .. }
            | Self::GetProjectMetrics {}
            | Self::GetProjectHistory { .. }
            | Self::GetProjectActivity { details: false } => Role::Member,
            Self::GetProjectActivity { details: true }
            | Self::GetProjectTimeline {}
            | Self::GetTask { .. }
            | Self::GetTaskResult { .. }
            | Self::ListTaskAttachments { .. }
            | Self::DownloadTaskAttachment { .. }
            | Self::GetTaskHistory { .. }
            | Self::AddTask { .. }
            | Self::ListFailedTasks {}
            | Self::DeleteTask { .. } => Role::Admin,
        }
    }

    pub(super) async fn run(self, session: Session) -> Result<Response, Error> {
        match self {
            Self::GetProjectStatus {
                updates: true,
                since,
                current_only,
            } => {
                session
                    .execute(move |s, c| s.dashboard(c, since.as_deref(), current_only))
                    .await
            }
            Self::GetProjectStatus {
                updates: false,
                since: None,
                current_only: false,
            } => session.execute(|s, c| s.project_status(c)).await,
            Self::GetProjectStatus { .. } => Err(Error::BAD_INPUT),
            Self::GetProjectMetrics {} => session.execute(|s, c| s.project_metrics(c)).await,
            Self::GetProjectHistory { page, query } => {
                // Budget 1 KiB per row on small Masters. A fixed width for
                // the session keeps page numbers and search offsets aligned.
                let size = (session.limit / 1024).clamp(1, 50) as u32;
                session
                    .execute(move |s, c| s.project_history(c, page, size, query.trim()))
                    .await
            }
            Self::GetProjectActivity { details } => {
                session
                    .execute(move |s, c| s.project_activity(c, details))
                    .await
            }
            Self::GetProjectTimeline {} => session.timeline().await,
            Self::GetTask { task_id } => session.task(task_id).await,
            Self::GetTaskResult { task_id } => session.result(task_id).await,
            Self::ListTaskAttachments { task_id, offset } => session.files(task_id, offset).await,
            Self::DownloadTaskAttachment {
                task_id,
                attachment_id,
            } => session.download(task_id, attachment_id).await,
            Self::GetTaskHistory { task_id } => {
                session
                    .execute(move |s, c| s.task_history(c, &task_id))
                    .await
            }
            Self::AddTask {
                name,
                depends_on,
                payload_json,
                scope,
            } => {
                let task = store::NewTask {
                    depends_on,
                    payload: payload_json.into_bytes(),
                    scope,
                };
                session
                    .execute(move |s, c| s.add_named_task(c, &task, name.as_deref()))
                    .await
            }
            Self::ListFailedTasks {} => {
                session
                    .execute(|s, c| s.list_failed_tasks(c).map(|tasks| FailureList { tasks }))
                    .await
            }
            Self::DeleteTask {
                task_id,
                expected_node_version,
            } => {
                session
                    .execute(move |s, c| {
                        s.delete_task(c, &task_id, expected_node_version.map(|v| v.0))
                    })
                    .await
            }
        }
    }
}

fn task_scope<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Vec<store::Grant>, D::Error> {
    let grants = Vec::<Object<store::Grant>>::deserialize(input)?;
    Ok(grants.into_iter().map(|Object(g)| g).collect())
}

// An omitted precondition is valid for a pending leaf. An explicitly
// supplied null must never turn a checked deletion into an unchecked one.
fn optional_version<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<Version>, D::Error> {
    Version::deserialize(input).map(Some)
}

/// Accept the exact decimal strings emitted by the workspace and JSON
/// integers that cannot have been rounded by a browser.
#[derive(Deserialize)]
#[serde(try_from = "Counter")]
pub(super) struct Version(u64);

#[derive(Deserialize)]
#[serde(untagged)]
enum Counter {
    Text(String),
    Number(u64),
}

impl TryFrom<Counter> for Version {
    type Error = &'static str;
    fn try_from(input: Counter) -> Result<Self, Self::Error> {
        match input {
            Counter::Text(value)
                if let Ok(n) = value.parse::<u64>()
                    && n.to_string() == value =>
            {
                Ok(Self(n))
            }
            Counter::Number(n) if n < (1_u64 << 53) => Ok(Self(n)),
            _ => Err("expected a decimal version or an exact integer"),
        }
    }
}
