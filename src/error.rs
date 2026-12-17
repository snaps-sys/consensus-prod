use serde::{Deserialize, Serialize};

/// constructor validation errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ValidationError {
    AbsolutePathRequired,
    ConfidenceOutOfRange,
    EmptyPayloadHash,
    WorkersDoNotMatchCut,
}

/// apply transition errors; state is unchanged on any error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ApplyError {
    FailureConflict,
    IdempotencyConflict,
    InvalidEntryContext,
    InvalidTransition,
    JobTerminal,
    LeaseConflict,
    NotFound,
    ResultConflict,
    StaleLease,
    StaleTerm,
}
