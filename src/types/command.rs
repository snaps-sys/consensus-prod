use crate::id::{IncidentId, JobId};
use crate::types::entry::{KCut, LeaseToken, Workers};
use crate::types::outcome::{Failure, InferenceResult};
use std::path::PathBuf;

/// `payload_hash` dedups retries of the same `job_id`; `photo_path` is a shared absolute path
/// that apply stores but never touches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmitJob {
    job_id: JobId,
    incident_id: IncidentId,
    payload_hash: String,
    photo_path: PathBuf,
    // TODO trace_id
}

impl SubmitJob {
    #[must_use]
    pub fn new(
        job_id: JobId,
        incident_id: IncidentId,
        payload_hash: String,
        photo_path: PathBuf,
    ) -> Self {
        Self {
            job_id,
            incident_id,
            payload_hash,
            photo_path,
        }
    }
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

impl ClaimJob {
    #[must_use]
    pub fn new(
        job_id: JobId,
        expected_lease_token: Option<LeaseToken>,
        workers: Workers,
        cut_k: KCut,
    ) -> Self {
        Self {
            job_id,
            expected_lease_token,
            workers,
            cut_k,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AckCallback {
    job_id: JobId,
    // TODO trace_id
}

impl AckCallback {
    #[must_use]
    pub fn new(job_id: JobId) -> Self {
        Self { job_id }
    }
}

/// `token` must equal the active lease token; `result` drives duplicate/conflict checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteJob {
    job_id: JobId,
    token: LeaseToken,
    result: InferenceResult,
    // TODO trace_id
}

impl CompleteJob {
    #[must_use]
    pub fn new(job_id: JobId, token: LeaseToken, result: InferenceResult) -> Self {
        Self {
            job_id,
            token,
            result,
        }
    }
}

/// `token` must equal the active lease token; `fail_reason` drives duplicate/conflict checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailJob {
    job_id: JobId,
    token: LeaseToken,
    fail_reason: Failure,
    // TODO trace_id
}

impl FailJob {
    #[must_use]
    pub fn new(job_id: JobId, token: LeaseToken, fail_reason: Failure) -> Self {
        Self {
            job_id,
            token,
            fail_reason,
        }
    }
}
