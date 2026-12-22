use crate::error::ApplyError;
use crate::id::{IncidentId, JobId, RequestId};
use crate::types::{
    command::{AckCallback, ClaimJob, CompleteJob, FailJob, SubmitJob},
    entry::{EntryContext, KCut, LeaseToken, Workers},
    outcome::{Failure, InferenceResult, Outcome, Reply},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

mod ack;
mod claim;
mod complete;
mod fail;
mod submit;

/// job map mutated only by apply, in log order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateMachine {
    jobs: BTreeMap<JobId, Shell>,
}

impl StateMachine {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn from_jobs(jobs: BTreeMap<JobId, Shell>) -> Self {
        Self { jobs }
    }

    pub(crate) fn insert(&mut self, job_id: JobId, shell: Shell) {
        self.jobs.insert(job_id, shell);
    }

    #[must_use]
    pub fn get(&self, job_id: &JobId) -> Option<&Shell> {
        self.jobs.get(job_id)
    }

    pub fn jobs(&self) -> impl Iterator<Item = (&JobId, &Shell)> {
        self.jobs.iter()
    }

    /// applies one committed command in log order.
    ///
    /// # Errors
    /// returns an apply error without changing state.
    pub fn apply(&mut self, entry: EntryContext, log: Log) -> Result<Reply, ApplyError> {
        match log {
            Log::SubmitJob(cmd) => submit::apply(self, entry, cmd),
            Log::ClaimJob(cmd) => claim::apply(self, entry, &cmd),
            Log::CompleteJob(cmd) => complete::apply(self, &cmd),
            Log::AckCallback(cmd) => ack::apply(self, &cmd),
            Log::FailJob(cmd) => fail::apply(self, cmd),
        }
    }
}

/// replicated job metadata; request id is the stored submit job log index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shell {
    incident_id: IncidentId,
    request_id: RequestId,
    path: PathBuf,
    payload_hash: String,
    phase: JobPhase,
    #[serde(default)]
    cut_k: Option<KCut>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trace_id: Option<String>,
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
    pub fn path(&self) -> &Path {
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

    #[must_use]
    pub fn cut_k(&self) -> Option<KCut> {
        self.cut_k
    }

    #[must_use]
    pub fn trace_id(&self) -> Option<&str> {
        self.trace_id.as_deref()
    }
}

/// replicated command payload; entry context travels beside it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Log {
    SubmitJob(SubmitJob),
    ClaimJob(ClaimJob),
    CompleteJob(CompleteJob),
    AckCallback(AckCallback),
    FailJob(FailJob),
    // Prunejobs, TODO
}

impl Log {
    #[must_use]
    pub fn job_id(&self) -> &JobId {
        match self {
            Self::SubmitJob(cmd) => &cmd.job_id,
            Self::ClaimJob(cmd) => &cmd.job_id,
            Self::CompleteJob(cmd) => &cmd.job_id,
            Self::FailJob(cmd) => &cmd.job_id,
            Self::AckCallback(cmd) => &cmd.job_id,
        }
    }

    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::SubmitJob(_) => "submit_job",
            Self::ClaimJob(_) => "claim_job",
            Self::CompleteJob(_) => "complete_job",
            Self::FailJob(_) => "fail_job",
            Self::AckCallback(_) => "ack_callback",
        }
    }
}

impl fmt::Display for Log {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::{LogIndex, Term};
    use std::num::{NonZeroU16, NonZeroU64};

    fn job_id() -> JobId {
        JobId::new("incident:hash".into()).unwrap()
    }

    fn incident_id() -> IncidentId {
        IncidentId::new("incident".into()).unwrap()
    }

    fn worker(id: u16) -> NonZeroU16 {
        NonZeroU16::new(id).unwrap()
    }

    fn entry(term_value: u64, index_value: u64) -> EntryContext {
        let term = Term::new(NonZeroU64::new(term_value).unwrap());
        let index = LogIndex::new(NonZeroU64::new(index_value).unwrap());
        EntryContext::new(term, index)
    }

    fn lease(term_value: u64, index_value: u64) -> LeaseToken {
        LeaseToken::from(entry(term_value, index_value))
    }

    fn workers(cut: u64) -> Workers {
        if cut == 0 {
            Workers::new(Some(worker(1)), None)
        } else {
            Workers::new(Some(worker(1)), Some(worker(2)))
        }
    }

    fn result(label: bool, confidence: u8) -> InferenceResult {
        InferenceResult::new(label, confidence).unwrap()
    }

    fn submit_log(hash: &str) -> Log {
        Log::SubmitJob(
            SubmitJob::new(
                job_id(),
                incident_id(),
                hash.into(),
                PathBuf::from("/tmp/photo.jpg"),
            )
            .unwrap(),
        )
    }

    fn claim_log(expected: Option<LeaseToken>, cut: u64) -> Log {
        Log::ClaimJob(ClaimJob::new(job_id(), expected, workers(cut), KCut::new(cut)).unwrap())
    }

    fn complete_log(token: LeaseToken, label: bool, confidence: u8) -> Log {
        Log::CompleteJob(CompleteJob::new(job_id(), token, result(label, confidence)))
    }

    fn fail_log(token: LeaseToken, reason: Failure) -> Log {
        Log::FailJob(FailJob::new(job_id(), token, reason))
    }

    fn ack_log() -> Log {
        Log::AckCallback(AckCallback::new(job_id()))
    }

    fn pending_with(hash: &str) -> StateMachine {
        let mut state = StateMachine::new();
        assert_eq!(
            state.apply(entry(1, 1), submit_log(hash)),
            Ok(Reply::Created)
        );
        state
    }

    fn leased(term_value: u64, index_value: u64) -> StateMachine {
        let mut state = pending_with("hash");
        assert_eq!(
            state.apply(entry(term_value, index_value), claim_log(None, 0)),
            Ok(Reply::Transitioned)
        );
        state
    }

    fn assert_err(state: &mut StateMachine, entry: EntryContext, log: Log, expected: ApplyError) {
        let before = state.clone();
        assert_eq!(state.apply(entry, log), Err(expected));
        assert_eq!(*state, before);
    }

    #[test]
    fn submit_dedups_and_preserves_state() {
        let mut state = StateMachine::new();
        assert_eq!(
            state.apply(entry(1, 7), submit_log("hash")),
            Ok(Reply::Created)
        );
        assert_eq!(
            state.get(&job_id()).unwrap().request_id(),
            RequestId::from(LogIndex::new(NonZeroU64::new(7).unwrap()))
        );
        let before = state.clone();
        assert_eq!(
            state.apply(entry(2, 8), submit_log("hash")),
            Ok(Reply::Duplicate)
        );
        assert_eq!(state, before);
        assert_err(
            &mut state,
            entry(2, 9),
            submit_log("other"),
            ApplyError::IdempotencyConflict,
        );
    }

    #[test]
    fn claim_fences_leases() {
        let mut state = pending_with("hash");
        assert_eq!(
            state.apply(entry(2, 3), claim_log(None, 0)),
            Ok(Reply::Transitioned)
        );
        assert_eq!(
            state.get(&job_id()).unwrap().phase(),
            &JobPhase::Leased {
                token: lease(2, 3),
                workers: workers(0),
                cut_k: KCut::new(0),
            }
        );
        assert_err(
            &mut state,
            entry(1, 4),
            claim_log(None, 0),
            ApplyError::StaleTerm,
        );
        assert_err(
            &mut state,
            entry(2, 4),
            claim_log(Some(lease(2, 3)), 0),
            ApplyError::LeaseConflict,
        );
        assert_err(
            &mut state,
            entry(3, 4),
            claim_log(None, 0),
            ApplyError::LeaseConflict,
        );
        assert_eq!(
            state.apply(entry(3, 4), claim_log(Some(lease(2, 3)), 3)),
            Ok(Reply::Transitioned)
        );
        assert_eq!(
            state.get(&job_id()).unwrap().phase(),
            &JobPhase::Leased {
                token: lease(3, 4),
                workers: workers(3),
                cut_k: KCut::new(3),
            }
        );
        assert_eq!(state.get(&job_id()).unwrap().cut_k(), Some(KCut::new(3)));
    }

    #[test]
    fn cut_k_retains_after_lease() {
        let mut state = pending_with("hash");
        assert_eq!(state.get(&job_id()).unwrap().cut_k(), None);
        assert_eq!(
            state.apply(entry(2, 3), claim_log(None, 3)),
            Ok(Reply::Transitioned)
        );
        assert_eq!(state.get(&job_id()).unwrap().cut_k(), Some(KCut::new(3)));
        let token = lease(2, 3);
        assert_eq!(
            state.apply(entry(4, 4), complete_log(token, true, 90)),
            Ok(Reply::Transitioned)
        );
        assert_eq!(state.get(&job_id()).unwrap().cut_k(), Some(KCut::new(3)));
        assert_eq!(state.apply(entry(5, 5), ack_log()), Ok(Reply::Transitioned));
        assert_eq!(state.get(&job_id()).unwrap().cut_k(), Some(KCut::new(3)));

        let mut failed = pending_with("hash");
        assert_eq!(
            failed.apply(entry(2, 3), claim_log(None, 3)),
            Ok(Reply::Transitioned)
        );
        assert_eq!(
            failed.apply(entry(4, 4), fail_log(token, Failure::BadPath)),
            Ok(Reply::Transitioned)
        );
        assert_eq!(failed.get(&job_id()).unwrap().cut_k(), Some(KCut::new(3)));
        assert_eq!(
            failed.apply(entry(5, 5), ack_log()),
            Ok(Reply::Transitioned)
        );
        assert_eq!(failed.get(&job_id()).unwrap().cut_k(), Some(KCut::new(3)));
    }

    #[test]
    fn terminal_transitions_are_idempotent() {
        let mut state = leased(2, 3);
        let token = lease(2, 3);
        assert_err(
            &mut state,
            entry(4, 4),
            complete_log(lease(1, 1), true, 90),
            ApplyError::StaleLease,
        );
        assert_eq!(
            state.apply(entry(4, 4), complete_log(token, true, 90)),
            Ok(Reply::Transitioned)
        );
        let before = state.clone();
        assert_eq!(
            state.apply(entry(5, 5), complete_log(token, true, 90)),
            Ok(Reply::Duplicate)
        );
        assert_eq!(state, before);
        assert_err(
            &mut state,
            entry(5, 5),
            complete_log(token, false, 90),
            ApplyError::ResultConflict,
        );
        assert_eq!(state.apply(entry(5, 5), ack_log()), Ok(Reply::Transitioned));
        let before = state.clone();
        assert_eq!(state.apply(entry(6, 6), ack_log()), Ok(Reply::Duplicate));
        assert_eq!(state, before);
        assert_err(
            &mut state,
            entry(6, 6),
            fail_log(token, Failure::BadPath),
            ApplyError::JobTerminal,
        );

        let mut failed = leased(2, 3);
        assert_eq!(
            failed.apply(entry(4, 4), fail_log(token, Failure::BadPath)),
            Ok(Reply::Transitioned)
        );
        let before = failed.clone();
        assert_eq!(
            failed.apply(entry(5, 5), fail_log(token, Failure::BadPath)),
            Ok(Reply::Duplicate)
        );
        assert_eq!(failed, before);
        assert_err(
            &mut failed,
            entry(5, 5),
            fail_log(token, Failure::InvalidInput),
            ApplyError::FailureConflict,
        );
        assert_eq!(
            failed.apply(entry(5, 5), ack_log()),
            Ok(Reply::Transitioned)
        );
        let before = failed.clone();
        assert_eq!(failed.apply(entry(6, 6), ack_log()), Ok(Reply::Duplicate));
        assert_eq!(failed, before);
        assert_err(
            &mut failed,
            entry(6, 6),
            complete_log(token, true, 90),
            ApplyError::JobTerminal,
        );
    }
}
