use super::*;
use crate::access::AccessError;
use serde_json::ser::{Formatter, Serializer};
use std::io::{self, Write};

/// JSON numbers cannot represent all SQLite counters exactly in JavaScript.
/// Use decimal strings for 64-bit integers, including task versions.
struct Browser;

impl Formatter for Browser {
    fn write_u64<W: ?Sized + Write>(&mut self, out: &mut W, n: u64) -> io::Result<()> {
        write!(out, "\"{n}\"")
    }
    fn write_i64<W: ?Sized + Write>(&mut self, out: &mut W, n: i64) -> io::Result<()> {
        write!(out, "\"{n}\"")
    }
}

struct Buffer {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for Buffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.bytes.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn encode(data: &impl Serialize, limit: usize) -> Result<Vec<u8>, Error> {
    let mut buf = Buffer {
        bytes: Vec::new(),
        limit,
    };
    data.serialize(&mut Serializer::with_formatter(&mut buf, Browser))
        .map_err(|e| {
            if e.io_error_kind() == Some(io::ErrorKind::FileTooLarge) {
                Error::OUTPUT_LIMIT
            } else {
                Error::UNAVAILABLE
            }
        })?;
    Ok(buf.bytes)
}

#[derive(Debug)]
pub(super) struct Error(StatusCode, &'static str);

impl Error {
    pub const BAD_INPUT: Self = Self(StatusCode::BAD_REQUEST, "INVALID_REQUEST");
    pub const FORBIDDEN: Self = Self(StatusCode::FORBIDDEN, "PERMISSION_DENIED");
    pub const ORIGIN: Self = Self(StatusCode::FORBIDDEN, "CROSS_ORIGIN");
    pub const MEDIA_TYPE: Self = Self(StatusCode::UNSUPPORTED_MEDIA_TYPE, "EXPECTED_JSON");
    pub const TOO_LARGE: Self = Self(StatusCode::PAYLOAD_TOO_LARGE, "REQUEST_TOO_LARGE");
    pub const TIMEOUT: Self = Self(StatusCode::REQUEST_TIMEOUT, "REQUEST_TIMEOUT");
    pub const UNAVAILABLE: Self = Self(StatusCode::SERVICE_UNAVAILABLE, "UNAVAILABLE");
    const OUTPUT_LIMIT: Self = Self(StatusCode::UNPROCESSABLE_ENTITY, "RESPONSE_TOO_LARGE");
}

impl From<AccessError> for Error {
    fn from(error: AccessError) -> Self {
        match error {
            AccessError::Unauthenticated => Self(StatusCode::UNAUTHORIZED, "UNAUTHENTICATED"),
            AccessError::Forbidden => Self::FORBIDDEN,
            AccessError::InvalidIdentity => Self::BAD_INPUT,
            AccessError::Rejected(reason) => {
                use store::Rejection::*;
                let status = match reason {
                    MissingTask | MissingEdge => StatusCode::NOT_FOUND,
                    AttachmentTooLarge | SplitTooLarge | BatchTooLarge => {
                        StatusCode::PAYLOAD_TOO_LARGE
                    }
                    InvalidPayload
                    | InvalidName
                    | InvalidBatch
                    | InvalidOutputs
                    | InvalidFailure
                    | InvalidScope
                    | InvalidArtifact
                    | InvalidRevision
                    | InvalidDelivery
                    | InvalidAttachment
                    | EmptySplit
                    | Cycle
                    | DuplicatePrerequisite(_)
                    | InvalidLocalId(_) => StatusCode::UNPROCESSABLE_ENTITY,
                    RequestConflict
                    | InstanceConflict
                    | TaskNotDone
                    | StaleFailure
                    | WrongSnapshot
                    | UnavailableAttachment
                    | StaleNode
                    | StaleDeletion { .. }
                    | StaleGraph
                    | NotPending
                    | NotRunning
                    | StaleArtifact
                    | LeaseLost
                    | MissingPrerequisite(_)
                    | HasDependents(_)
                    | NotDeletable { .. } => StatusCode::CONFLICT,
                };
                Self(status, reason.code())
            }
            AccessError::Backend(cause) => {
                tracing::error!(%cause,"web project operation failed");
                Self::UNAVAILABLE
            }
        }
    }
}

/// Never include arbitrary submitted values in errors. The only variable
/// fields here are the recorded state and permanent IDs from the graph.
#[derive(Serialize)]
pub(super) struct Blocked {
    code: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    task_state: Option<crate::schedule::Status>,
    related_task_ids: Vec<String>,
}

impl TryFrom<store::Rejection> for Blocked {
    type Error = store::Rejection;

    fn try_from(reason: store::Rejection) -> Result<Self, Self::Error> {
        let code = reason.code();
        let (task_state, related_task_ids) = match reason {
            store::Rejection::HasDependents(ids) => (None, ids),
            store::Rejection::StaleDeletion { status, successors }
            | store::Rejection::NotDeletable { status, successors } => (Some(status), successors),
            other => return Err(other),
        };
        Ok(Self {
            code,
            task_state,
            related_task_ids,
        })
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        // Only static codes cross this boundary. Never echo credentials or
        // server-side diagnostics into a response.
        let body = serde_json::json!({"code":self.1}).to_string();
        (self.0, [(header::CONTENT_TYPE, "application/json")], body).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserve_large_versions_and_count_the_actual_encoded_bytes() {
        let numbers = (9_007_199_254_740_993_u64, i64::MAX, false);
        let expected = br#"["9007199254740993","9223372036854775807",false]"#;
        assert_eq!(encode(&numbers, expected.len()).unwrap(), expected);
        assert_eq!(
            encode(&numbers, expected.len() - 1).unwrap_err().1,
            "RESPONSE_TOO_LARGE"
        );
    }
}
