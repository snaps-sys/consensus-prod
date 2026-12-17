use serde::{Deserialize, Serialize};
use std::fmt;

/// constructor validation errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ValidationError {
    AbsolutePathRequired,
    ConfidenceOutOfRange,
    EmptyPayloadHash,
    WorkersDoNotMatchCut,
}

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::AbsolutePathRequired => "absolute path required",
            Self::ConfidenceOutOfRange => "confidence outside 1..=100",
            Self::EmptyPayloadHash => "payload hash is empty",
            Self::WorkersDoNotMatchCut => "workers do not match cut",
        })
    }
}

impl std::error::Error for ValidationError {}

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

impl fmt::Display for ApplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::FailureConflict => "failure conflicts with stored failure",
            Self::IdempotencyConflict => "job id already has a different payload",
            Self::InvalidEntryContext => "invalid raft entry context",
            Self::InvalidTransition => "transition is invalid for current phase",
            Self::JobTerminal => "job is already terminal",
            Self::LeaseConflict => "lease token does not match",
            Self::NotFound => "job not found",
            Self::ResultConflict => "result conflicts with stored result",
            Self::StaleLease => "lease token is stale",
            Self::StaleTerm => "entry term is behind lease term",
        })
    }
}

impl std::error::Error for ApplyError {}
