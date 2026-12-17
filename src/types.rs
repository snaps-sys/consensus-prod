use crate::id::{IncidentId, JobId, LogIndex, Term};
use std::{
    num::NonZeroU16,
    path::PathBuf,
};

/// context of the command's own log entry; supplied by raft, never carried in the command payload.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct EntryContext {
    term: Term,
    log_index: LogIndex,
}

impl EntryContext {
    #[must_use]
    pub fn term(self) -> Term {
        self.term
    }

    #[must_use]
    pub fn log_index(self) -> LogIndex {
        self.log_index
    }
}

/// workers assigned to the claim: `a` runs `PART_FIRST` or full model, `b` runs `PART_SECOND`.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Workers {
    a: Option<NonZeroU16>,
    b: Option<NonZeroU16>,
}

/// chosen cut `k*`, legal against `cuts.csv`; 0 means full model on one worker.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct KCut {
    layer: u64,
}

/// terminal inference result; decides which callback payload is sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Success(InferenceResult),
    Failure(Failure),
}

/// lease identity taken from the claiming `ClaimJob` entry's `EntryContext`.
/// term ordering gates higher-term reclaim; index breaks ties within a term.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct LeaseToken {
    term: Term,
    index: LogIndex,
}

impl From<EntryContext> for LeaseToken {
    fn from(entry: EntryContext) -> Self {
        Self {
            term: entry.term,
            index: entry.log_index,
        }
    }
}

/// owned apply receipt; each command returns a subset of these variants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Created,
    Transitioned,
    Duplicate,
}

/// binary classifier output. confidence scale is not fixed yet; equality is compared across
/// nodes for `ResultConflict`.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct InferenceResult {
    label: bool,
    confidence: u8,
}

/// terminal broker failure reasons; transient worker errors stay local to the broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    BadPath,
    InvalidInput,
    InternalError,
    RetryExhausted,
}

/// `payload_hash` dedups retries of the same `job_id`; `photo_path` is a shared absolute path
/// that apply stores but never touches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmitJob {
    job_id: JobId,
    incident_id: IncidentId,
    payload_hash: String,
    photo_path: PathBuf, // just a reference , no manipulation
                         // TODO trace_id
}

/// `expected_lease_token = None` only claims `Pending`; `Some(token)` must match to replace a
/// lower-term lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimJob {
    job_id: JobId,
    expected_lease_token: Option<LeaseToken>,
    workers: Workers,
    cut_k: KCut,
    // TODO trace_id
}

/// backend received the callback; commits `Done` or `Failed`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AckCallback {
    job_id: JobId,
    // TODO trace_id
}

/// `token` must equal the active lease token; `result` drives duplicate/conflict checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteJob {
    job_id: JobId,
    token: LeaseToken,
    result: InferenceResult,
    // TODO trace_id
}

/// `token` must equal the active lease token; `fail_reason` drives duplicate/conflict checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailJob {
    job_id: JobId,
    token: LeaseToken,
    fail_reason: Failure,
    // TODO trace_id
}
