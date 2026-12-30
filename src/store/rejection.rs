use super::Rejection;

impl Rejection {
    /// Machine-readable business code shared by all transports.
    pub fn code(&self) -> &'static str {
        match self {
            Self::RequestConflict => "REQUEST_CONFLICT",
            Self::InstanceConflict => "INSTANCE_CONFLICT",
            Self::InvalidPayload => "INVALID_PAYLOAD",
            Self::InvalidName => "INVALID_NAME",
            Self::InvalidOutputs => "INVALID_OUTPUTS",
            Self::InvalidFailure => "INVALID_FAILURE",
            Self::StaleFailure => "STALE_FAILURE",
            Self::MissingPrerequisite(..) => "MISSING_PREREQUISITE",
            Self::DuplicatePrerequisite(..) => "DUPLICATE_PREREQUISITE",
            Self::InvalidScope => "INVALID_SCOPE",
            Self::InvalidArtifact => "INVALID_ARTIFACT",
            Self::WrongSnapshot => "WRONG_SNAPSHOT",
            Self::InvalidRevision => "INVALID_REVISION",
            Self::InvalidDelivery => "INVALID_DELIVERY",
            Self::SplitTooLarge => "SPLIT_TOO_LARGE",
            Self::BatchTooLarge => "BATCH_TOO_LARGE",
            Self::InvalidBatch => "INVALID_BATCH",
            Self::InvalidAttachment => "INVALID_ATTACHMENT",
            Self::UnavailableAttachment => "UNAVAILABLE_ATTACHMENT",
            Self::AttachmentTooLarge => "ATTACHMENT_TOO_LARGE",
            Self::EmptySplit => "EMPTY_SPLIT",
            Self::InvalidLocalId(..) => "INVALID_LOCAL_ID",
            Self::Cycle => "CYCLE",
            Self::MissingTask => "MISSING_TASK",
            Self::TaskNotDone => "TASK_NOT_DONE",
            Self::StaleDeletion {
                status: crate::schedule::Status::Failed,
                ..
            } => "STALE_FAILURE",
            Self::StaleNode | Self::StaleDeletion { .. } => "STALE_NODE",
            Self::StaleGraph => "STALE_GRAPH",
            Self::NotPending => "NOT_PENDING",
            Self::NotRunning => "NOT_RUNNING",
            Self::MissingEdge => "MISSING_EDGE",
            Self::StaleArtifact => "STALE_ARTIFACT",
            Self::HasDependents(..) => "HAS_DEPENDENTS",
            Self::NotDeletable { .. } => "NOT_DELETABLE",
            Self::LeaseLost => "LEASE_LOST",
        }
    }
}
