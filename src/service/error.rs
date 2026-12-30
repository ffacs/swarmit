use prost::Message;
use tonic::{Code, Status, metadata::MetadataValue};

use crate::{access::AccessError, rpc, store::Rejection};

const DETAIL: &str = "swarmit-rejection-bin";

pub(super) fn has_rejection(status: &Status) -> bool {
    status.metadata().get_bin(DETAIL).is_some()
}

/// Read the structured refusal attached by the Master. Transport, permission
/// and transient storage errors carry no durable business receipt here.
pub fn rejection(status: &Status) -> Option<rpc::Rejection> {
    let bytes = status.metadata().get_bin(DETAIL)?.to_bytes().ok()?;
    rpc::Rejection::decode(bytes).ok()
}

impl From<AccessError> for Status {
    fn from(error: AccessError) -> Self {
        match error {
            AccessError::Unauthenticated => Status::unauthenticated("authentication required"),
            AccessError::Forbidden => Status::permission_denied("permission denied"),
            AccessError::InvalidIdentity => {
                Status::invalid_argument("missing project or request ID")
            }
            AccessError::Rejected(reason) => refused(reason),
            AccessError::Backend(crate::writer::WriterError::Store(
                crate::store::Error::AssignmentTooLarge,
            )) => Status::resource_exhausted("assignment exceeds the response size limit"),
            AccessError::Backend(crate::writer::WriterError::Store(
                error @ crate::store::Error::BatchResponseTooLarge,
            )) => Status::resource_exhausted(error.to_string()),
            AccessError::Backend(cause) => {
                tracing::error!(%cause,"project operation failed");
                Status::unavailable("project temporarily unavailable")
            }
        }
    }
}

impl From<Rejection> for rpc::Rejection {
    fn from(reason: Rejection) -> Self {
        let mut detail = Self {
            code: reason.code().into(),
            ..Default::default()
        };
        match reason {
            Rejection::HasDependents(ids) => detail.related_task_ids = ids,
            Rejection::NotDeletable { status, successors }
            | Rejection::StaleDeletion { status, successors } => {
                detail.related_task_ids = successors;
                detail.task_state = Some(rpc::TaskState::from(status).into());
            }
            _ => (),
        }
        detail
    }
}

fn refused(reason: Rejection) -> Status {
    use Rejection::*;
    // Keep status messages bounded. Never reflect arbitrary input strings.
    let (code, message) = match &reason {
        RequestConflict | InstanceConflict => (Code::AlreadyExists, reason.to_string()),
        MissingTask | MissingEdge => (Code::NotFound, reason.to_string()),
        AttachmentTooLarge | SplitTooLarge | BatchTooLarge => {
            (Code::ResourceExhausted, reason.to_string())
        }
        InvalidScope => (
            Code::InvalidArgument,
            "invalid artifact scope (artifact must exist in project, paths must be valid relative prefixes and empty for file artifacts, and split child grants must stay within parent scope)".into(),
        ),
        InvalidPayload | InvalidName | InvalidBatch | InvalidOutputs | InvalidFailure
        | InvalidArtifact | InvalidRevision | InvalidDelivery
        | InvalidAttachment | EmptySplit | Cycle => (Code::InvalidArgument, reason.to_string()),
        DuplicatePrerequisite(_) => (Code::InvalidArgument, "duplicate prerequisite".into()),
        InvalidLocalId(_) => (
            Code::InvalidArgument,
            "invalid or duplicate local task ID".into(),
        ),
        MissingPrerequisite(_) => (Code::FailedPrecondition, "missing prerequisite".into()),
        HasDependents(_) => (
            Code::FailedPrecondition,
            "task still has direct successors".into(),
        ),
        NotDeletable { .. } => (
            Code::FailedPrecondition,
            "task is not an eligible leaf".into(),
        ),
        StaleFailure
        | TaskNotDone
        | WrongSnapshot
        | UnavailableAttachment
        | StaleNode
        | StaleDeletion { .. }
        | StaleGraph
        | NotPending
        | NotRunning
        | StaleArtifact
        | LeaseLost => (Code::FailedPrecondition, reason.to_string()),
    };
    // DeleteTask carries unbounded successor lists in the response body.
    let detail = rpc::Rejection {
        code: reason.code().into(),
        ..Default::default()
    };
    let mut status = Status::new(code, message);
    status
        .metadata_mut()
        .insert_bin(DETAIL, MetadataValue::from_bytes(&detail.encode_to_vec()));
    status
}
