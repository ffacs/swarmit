use super::Rejection;

impl Rejection {
    /// Machine-readable business code shared by all transports.
    pub fn code(&self) -> &'static str {
        match self {
            Self::BlankGoal => "BLANK_GOAL",
            Self::MissingRequirement => "MISSING_REQUIREMENT",
            Self::StaleRequirement => "STALE_REQUIREMENT",
            Self::InvalidConflict => "INVALID_CONFLICT",
            Self::RequestConflict => "REQUEST_CONFLICT",
            Self::InvalidPayload => "INVALID_PAYLOAD",
            Self::InvalidOutputs => "INVALID_OUTPUTS",
            Self::InvalidFailure => "INVALID_FAILURE",
            Self::StaleFailure => "STALE_FAILURE",
            Self::InvalidGuidance => "INVALID_GUIDANCE",
            Self::MissingPrerequisite(..) => "MISSING_PREREQUISITE",
            Self::DuplicatePrerequisite(..) => "DUPLICATE_PREREQUISITE",
            Self::InvalidScope => "INVALID_SCOPE",
            Self::InvalidArtifact => "INVALID_ARTIFACT",
            Self::WrongSnapshot => "WRONG_SNAPSHOT",
            Self::InvalidRevision => "INVALID_REVISION",
            Self::InvalidDelivery => "INVALID_DELIVERY",
            Self::SplitTooLarge => "SPLIT_TOO_LARGE",
            Self::InvalidAttachment => "INVALID_ATTACHMENT",
            Self::UnavailableAttachment => "UNAVAILABLE_ATTACHMENT",
            Self::AttachmentTooLarge => "ATTACHMENT_TOO_LARGE",
            Self::EmptySplit => "EMPTY_SPLIT",
            Self::InvalidLocalId(..) => "INVALID_LOCAL_ID",
            Self::Cycle => "CYCLE",
            Self::MissingTask => "MISSING_TASK",
            Self::StaleDeletion {
                status: crate::schedule::Status::Failed,
                ..
            } => "STALE_FAILURE",
            Self::StaleNode | Self::StaleDeletion { .. } => "STALE_NODE",
            Self::StaleGraph => "STALE_GRAPH",
            Self::NotPending => "NOT_PENDING",
            Self::MissingEdge => "MISSING_EDGE",
            Self::StaleArtifact => "STALE_ARTIFACT",
            Self::HasDependents(..) => "HAS_DEPENDENTS",
            Self::NotDeletable { .. } => "NOT_DELETABLE",
            Self::LeaseLost => "LEASE_LOST",
        }
    }
}
