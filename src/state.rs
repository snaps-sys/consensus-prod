use crate::id::{IncidentId, JobId, RequestId};
use crate::types::{
    command::{AckCallback, ClaimJob, CompleteJob, FailJob, SubmitJob},
    entry::{KCut, LeaseToken, Workers},
    outcome::{Failure, InferenceResult, Outcome},
};
use std::collections::HashMap;
use std::path::PathBuf;

/// job map mutated only by apply, in log order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StateMachine {
    jobs: HashMap<JobId, Shell>,
}

impl StateMachine {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn get(&self, job_id: &JobId) -> Option<&Shell> {
        self.jobs.get(job_id)
    }

    pub fn jobs(&self) -> impl Iterator<Item = (&JobId, &Shell)> {
        self.jobs.iter()
    }
}

/// replicated job metadata; `request_id` is the stored `SubmitJob` log index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Shell {
    incident_id: IncidentId,
    request_id: RequestId,
    path: PathBuf,
    payload_hash: String,
    phase: JobPhase,
}

impl Shell {
    #[must_use]
    pub fn incident_id(&self) -> &IncidentId {
        &self.incident_id
    }

    #[must_use]
    pub fn request_id(&self) -> RequestId {
        self.request_id
    }

    #[must_use]
    pub fn path(&self) -> &PathBuf {
        &self.path
    }

    #[must_use]
    pub fn payload_hash(&self) -> &str {
        &self.payload_hash
    }

    #[must_use]
    pub fn phase(&self) -> &JobPhase {
        &self.phase
    }
}

/// replicated command payload; `EntryContext` travels beside it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Log {
    SubmitJob(SubmitJob),
    ClaimJob(ClaimJob),
    CompleteJob(CompleteJob),
    AckCallback(AckCallback),
    FailJob(FailJob),
    // Prunejobs, TODO
}

/// visible states with the payload
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobPhase {
    Pending,
    Leased {
        token: LeaseToken,
        workers: Workers,
        cut_k: KCut,
    },
    AwaitingAck(Outcome),
    Done(InferenceResult),
    Failed(Failure),
}
