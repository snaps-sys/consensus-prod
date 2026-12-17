use crate::error::ValidationError;
use crate::id::{IncidentId, JobId};
use crate::types::entry::{KCut, LeaseToken, Workers};
use crate::types::outcome::{Failure, InferenceResult};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// payload hash dedups retries of same job id; photo path is a shared absolute path
/// that apply stores but never touches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitJob {
    pub(crate) job_id: JobId,
    pub(crate) incident_id: IncidentId,
    pub(crate) payload_hash: String,
    pub(crate) photo_path: PathBuf,
    // TODO trace_id
}

impl SubmitJob {
    /// # Errors
    /// returns absolute path required error for relative paths, empty hash error for empty hash.
    pub fn new(
        job_id: JobId,
        incident_id: IncidentId,
        payload_hash: String,
        photo_path: PathBuf,
    ) -> Result<Self, ValidationError> {
        if !photo_path.is_absolute() {
            return Err(ValidationError::AbsolutePathRequired);
        }
        if payload_hash.is_empty() {
            return Err(ValidationError::EmptyPayloadHash);
        }
        Ok(Self {
            job_id,
            incident_id,
            payload_hash,
            photo_path,
        })
    }
}

/// expected lease token None only claims pending; Some token must match to replace a
/// lower-term lease. cut 0 needs worker a; split cuts need both a and b.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimJob {
    pub(crate) job_id: JobId,
    pub(crate) expected_lease_token: Option<LeaseToken>,
    pub(crate) workers: Workers,
    pub(crate) cut_k: KCut,
    // TODO trace_id
}

impl ClaimJob {
    /// # Errors
    /// returns workers do not match cut error when worker set does not fit cut kind.
    pub fn new(
        job_id: JobId,
        expected_lease_token: Option<LeaseToken>,
        workers: Workers,
        cut_k: KCut,
    ) -> Result<Self, ValidationError> {
        let workers_ok = workers.a.is_some() && (workers.b.is_some() == (cut_k.layer > 0));
        if !workers_ok {
            return Err(ValidationError::WorkersDoNotMatchCut);
        }
        Ok(Self {
            job_id,
            expected_lease_token,
            workers,
            cut_k,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AckCallback {
    pub(crate) job_id: JobId,
    // TODO trace_id
}

impl AckCallback {
    #[must_use]
    pub fn new(job_id: JobId) -> Self {
        Self { job_id }
    }
}

/// token must equal active lease token; result drives duplicate and conflict checks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompleteJob {
    pub(crate) job_id: JobId,
    pub(crate) token: LeaseToken,
    pub(crate) result: InferenceResult,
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

/// token must equal active lease token; failure reason drives duplicate and conflict checks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailJob {
    pub(crate) job_id: JobId,
    pub(crate) token: LeaseToken,
    pub(crate) fail_reason: Failure,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::{IncidentId, LogIndex, Term};
    use std::num::{NonZeroU16, NonZeroU64};

    fn job() -> JobId {
        JobId::new("incident:hash".into()).unwrap()
    }

    fn incident() -> IncidentId {
        IncidentId::new("incident".into()).unwrap()
    }

    #[test]
    fn submit_rejects_relative_path() {
        let result = SubmitJob::new(job(), incident(), "hash".into(), PathBuf::from("photo.jpg"));
        assert_eq!(result, Err(ValidationError::AbsolutePathRequired));
    }

    #[test]
    fn submit_rejects_empty_hash() {
        let result = SubmitJob::new(
            job(),
            incident(),
            String::new(),
            PathBuf::from("/tmp/photo.jpg"),
        );
        assert_eq!(result, Err(ValidationError::EmptyPayloadHash));
        assert!(
            SubmitJob::new(
                job(),
                incident(),
                "hash".into(),
                PathBuf::from("/tmp/photo.jpg")
            )
            .is_ok()
        );
    }

    #[test]
    fn claim_requires_workers_for_cut() {
        let one = NonZeroU16::new(1).unwrap();
        let split = KCut::new(3);
        let result = ClaimJob::new(job(), None, Workers::new(Some(one), None), split);
        assert_eq!(result, Err(ValidationError::WorkersDoNotMatchCut));

        let split_ok = ClaimJob::new(job(), None, Workers::new(Some(one), Some(one)), split);
        assert!(split_ok.is_ok());

        let full = ClaimJob::new(job(), None, Workers::new(Some(one), None), KCut::new(0));
        assert!(full.is_ok());
        let full_two = ClaimJob::new(
            job(),
            None,
            Workers::new(Some(one), Some(one)),
            KCut::new(0),
        );
        assert_eq!(full_two, Err(ValidationError::WorkersDoNotMatchCut));

        let lease = crate::types::entry::LeaseToken::from(crate::types::entry::EntryContext::new(
            Term::new(NonZeroU64::new(1).unwrap()),
            LogIndex::new(NonZeroU64::new(1).unwrap()),
        ));
        assert_eq!(lease.term, Term::new(NonZeroU64::new(1).unwrap()));
    }
}
