//! Keep the browser's operation names and receipt fingerprints aligned
//! with the protobuf service, including expected versions and failure IDs.
use super::*;

#[derive(Deserialize)]
#[serde(tag = "method", deny_unknown_fields)]
pub(super) enum Operation {
    GetProjectStatus {
        requirement_id: Option<String>,
    },
    SubmitRequirement {
        goal: String,
    },
    ReviseRequirement {
        requirement_id: String,
        expected_requirement_version: Version,
        goal: String,
    },
    RetryPlanning {
        requirement_id: String,
        expected_requirement_version: Version,
        failure_id: String,
    },
    AddTask {
        depends_on: Vec<String>,
        // Transport the editor's text verbatim, including whitespace
        // and numbers beyond JavaScript's safe integer range.
        payload_json: String,
        #[serde(default, deserialize_with = "task_scope")]
        scope: Vec<store::Grant>,
    },
    ListFailedTasks {},
    RetryTask {
        task_id: String,
        expected_node_version: Version,
        guidance: Option<String>,
    },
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
            | Self::SubmitRequirement { .. }
            | Self::ReviseRequirement { .. } => Role::Member,
            Self::RetryPlanning { .. }
            | Self::AddTask { .. }
            | Self::ListFailedTasks {}
            | Self::RetryTask { .. }
            | Self::DeleteTask { .. } => Role::Admin,
        }
    }

    pub(super) async fn run(self, session: Session) -> Result<Response, Error> {
        match self {
            Self::GetProjectStatus { requirement_id } => {
                session
                    .execute(move |s, c| s.project_status(c, requirement_id.as_deref()))
                    .await
            }
            Self::SubmitRequirement { goal } => {
                session
                    .execute(move |s, c| s.submit_requirement(c, &goal))
                    .await
            }
            Self::ReviseRequirement {
                requirement_id,
                expected_requirement_version: Version(version),
                goal,
            } => {
                session
                    .execute(move |s, c| s.revise_requirement(c, &requirement_id, version, &goal))
                    .await
            }
            Self::RetryPlanning {
                requirement_id,
                expected_requirement_version: Version(version),
                failure_id,
            } => {
                session
                    .execute(move |s, c| s.retry_planning(c, &requirement_id, version, &failure_id))
                    .await
            }
            Self::AddTask {
                depends_on,
                payload_json,
                scope,
            } => {
                let task = store::NewTask {
                    depends_on,
                    payload: payload_json.into_bytes(),
                    scope,
                };
                session.execute(move |s, c| s.add_task(c, &task)).await
            }
            Self::ListFailedTasks {} => {
                session
                    .execute(|s, c| s.list_failed_tasks(c).map(|tasks| FailureList { tasks }))
                    .await
            }
            Self::RetryTask {
                task_id,
                expected_node_version: Version(version),
                guidance,
            } => {
                session
                    .execute(move |s, c| s.retry_task(c, &task_id, version, guidance.as_deref()))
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
