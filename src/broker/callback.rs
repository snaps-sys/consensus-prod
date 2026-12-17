use crate::id::{IncidentId, JobId};
use crate::types::outcome::Outcome;
use std::fmt;
use std::future::Future;
use std::pin::Pin;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallbackError {
    Transient(String),
    Permanent(String),
}

impl fmt::Display for CallbackError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transient(reason) => write!(f, "transient callback error: {reason}"),
            Self::Permanent(reason) => write!(f, "permanent callback error: {reason}"),
        }
    }
}

impl std::error::Error for CallbackError {}

pub type CallbackFuture<'a> = Pin<Box<dyn Future<Output = Result<(), CallbackError>> + Send + 'a>>;

/// payload for the idempotent `PATCH /api/v1/incidents/{id}/vision` callback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallbackEvent {
    pub incident_id: IncidentId,
    pub job_id: JobId,
    pub outcome: Outcome,
}

pub trait VisionCallback: Send + Sync {
    fn deliver(&self, event: CallbackEvent) -> CallbackFuture<'_>;
}
