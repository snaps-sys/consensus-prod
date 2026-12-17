use crate::error::ApplyError;
use crate::id::{IncidentId, JobId, RequestId};
use crate::types::{
    command::{AckCallback, ClaimJob, CompleteJob, FailJob, SubmitJob},
    entry::{EntryContext, KCut, LeaseToken, Workers},
    outcome::{Failure, InferenceResult, Outcome, Reply},
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

mod ack;
mod claim;
mod complete;
mod fail;
mod submit;

/// job map mutated only by apply, in log order.
#[derive(Debug, Clone, Default, PartialEq)]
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
#[derive(Debug, Clone, PartialEq)]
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
}

/// replicated command payload; entry context travels beside it.
#[derive(Debug, Clone, PartialEq)]
pub enum Log {
    SubmitJob(SubmitJob),
    ClaimJob(ClaimJob),
    CompleteJob(CompleteJob),
    AckCallback(AckCallback),
    FailJob(FailJob),
    // Prunejobs, TODO
}

/// visible states with the payload each carries.
#[derive(Debug, Clone, PartialEq)]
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

    fn term(value: u64) -> Term {
        Term::new(NonZeroU64::new(value).unwrap())
    }

    fn index(value: u64) -> LogIndex {
        LogIndex::new(NonZeroU64::new(value).unwrap())
    }

    fn entry(term_value: u64, index_value: u64) -> EntryContext {
        EntryContext::new(term(term_value), index(index_value))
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

    fn result(label: bool, confidence: f32) -> InferenceResult {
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

    fn complete_log(token: LeaseToken, label: bool, confidence: f32) -> Log {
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
    fn submit_creates_and_dedups() {
        let mut state = StateMachine::new();
        assert_eq!(
            state.apply(entry(2, 7), submit_log("hash")),
            Ok(Reply::Created)
        );

        let shell = state.get(&job_id()).unwrap();
        assert_eq!(shell.incident_id(), &incident_id());
        assert_eq!(shell.request_id(), RequestId::from(index(7)));
        assert_eq!(shell.payload_hash(), "hash");
        assert_eq!(shell.path(), Path::new("/tmp/photo.jpg"));
        assert_eq!(shell.phase(), &JobPhase::Pending);

        let before = state.clone();
        assert_eq!(
            state.apply(entry(3, 99), submit_log("hash")),
            Ok(Reply::Duplicate)
        );
        assert_eq!(state, before);
        assert_err(
            &mut state,
            entry(3, 100),
            submit_log("other"),
            ApplyError::IdempotencyConflict,
        );
    }

    #[test]
    fn claim_pending_creates_lease() {
        let mut state = pending_with("hash");
        let token = lease(1, 5);
        assert_err(
            &mut state,
            entry(1, 5),
            claim_log(Some(token), 0),
            ApplyError::LeaseConflict,
        );
        assert_eq!(
            state.apply(entry(1, 5), claim_log(None, 0)),
            Ok(Reply::Transitioned)
        );
        assert_eq!(
            state.get(&job_id()).unwrap().phase(),
            &JobPhase::Leased {
                token,
                workers: workers(0),
                cut_k: KCut::new(0),
            }
        );

        let mut empty = StateMachine::new();
        assert_err(
            &mut empty,
            entry(1, 1),
            claim_log(None, 0),
            ApplyError::NotFound,
        );
    }

    #[test]
    fn claim_leased_checks_term_and_expected_token() {
        let mut state = leased(2, 3);
        let current = lease(2, 3);
        assert_err(
            &mut state,
            entry(1, 9),
            claim_log(None, 0),
            ApplyError::StaleTerm,
        );
        assert_err(
            &mut state,
            entry(2, 9),
            claim_log(Some(current), 0),
            ApplyError::LeaseConflict,
        );
        assert_err(
            &mut state,
            entry(3, 9),
            claim_log(None, 0),
            ApplyError::LeaseConflict,
        );
        assert_err(
            &mut state,
            entry(3, 9),
            claim_log(Some(lease(1, 1)), 0),
            ApplyError::LeaseConflict,
        );

        assert_eq!(
            state.apply(entry(3, 9), claim_log(Some(current), 3)),
            Ok(Reply::Transitioned)
        );
        assert_eq!(
            state.get(&job_id()).unwrap().phase(),
            &JobPhase::Leased {
                token: lease(3, 9),
                workers: workers(3),
                cut_k: KCut::new(3),
            }
        );
    }

    #[test]
    fn complete_transitions_and_dedups() {
        let mut state = leased(2, 3);
        let token = lease(2, 3);
        assert_err(
            &mut state,
            entry(4, 4),
            complete_log(lease(1, 1), true, 0.9),
            ApplyError::StaleLease,
        );
        assert_eq!(
            state.apply(entry(4, 4), complete_log(token, true, 0.9)),
            Ok(Reply::Transitioned)
        );
        assert_eq!(
            state.get(&job_id()).unwrap().phase(),
            &JobPhase::AwaitingAck(Outcome::Success(result(true, 0.9)))
        );

        let before = state.clone();
        assert_eq!(
            state.apply(entry(5, 5), complete_log(token, true, 0.9)),
            Ok(Reply::Duplicate)
        );
        assert_eq!(state, before);
        assert_err(
            &mut state,
            entry(5, 5),
            complete_log(token, false, 0.9),
            ApplyError::ResultConflict,
        );
        assert_err(
            &mut state,
            entry(5, 5),
            fail_log(token, Failure::BadPath),
            ApplyError::JobTerminal,
        );

        assert_eq!(state.apply(entry(5, 5), ack_log()), Ok(Reply::Transitioned));
        assert_eq!(
            state.get(&job_id()).unwrap().phase(),
            &JobPhase::Done(result(true, 0.9))
        );
        let before = state.clone();
        assert_eq!(
            state.apply(entry(6, 6), complete_log(token, true, 0.9)),
            Ok(Reply::Duplicate)
        );
        assert_eq!(state, before);
        assert_err(
            &mut state,
            entry(6, 6),
            complete_log(token, false, 0.9),
            ApplyError::ResultConflict,
        );
        assert_err(
            &mut state,
            entry(6, 6),
            fail_log(token, Failure::BadPath),
            ApplyError::JobTerminal,
        );
        let before = state.clone();
        assert_eq!(state.apply(entry(6, 6), ack_log()), Ok(Reply::Duplicate));
        assert_eq!(state, before);
    }

    #[test]
    fn complete_rejects_invalid_states_and_missing_jobs() {
        let mut pending = pending_with("hash");
        assert_err(
            &mut pending,
            entry(1, 1),
            complete_log(lease(1, 1), true, 0.5),
            ApplyError::InvalidTransition,
        );
        let mut missing = StateMachine::new();
        assert_err(
            &mut missing,
            entry(1, 1),
            complete_log(lease(1, 1), true, 0.5),
            ApplyError::NotFound,
        );
    }

    #[test]
    fn fail_transitions_and_dedups() {
        let mut state = leased(2, 3);
        let token = lease(2, 3);
        assert_err(
            &mut state,
            entry(4, 4),
            fail_log(lease(1, 1), Failure::BadPath),
            ApplyError::StaleLease,
        );
        assert_eq!(
            state.apply(entry(4, 4), fail_log(token, Failure::BadPath)),
            Ok(Reply::Transitioned)
        );
        assert_eq!(
            state.get(&job_id()).unwrap().phase(),
            &JobPhase::AwaitingAck(Outcome::Failure(Failure::BadPath))
        );

        let before = state.clone();
        assert_eq!(
            state.apply(entry(5, 5), fail_log(token, Failure::BadPath)),
            Ok(Reply::Duplicate)
        );
        assert_eq!(state, before);
        assert_err(
            &mut state,
            entry(5, 5),
            fail_log(token, Failure::InvalidInput),
            ApplyError::FailureConflict,
        );
        assert_err(
            &mut state,
            entry(5, 5),
            complete_log(token, true, 0.5),
            ApplyError::JobTerminal,
        );

        assert_eq!(state.apply(entry(5, 5), ack_log()), Ok(Reply::Transitioned));
        assert_eq!(
            state.get(&job_id()).unwrap().phase(),
            &JobPhase::Failed(Failure::BadPath)
        );
        let before = state.clone();
        assert_eq!(
            state.apply(entry(6, 6), fail_log(token, Failure::BadPath)),
            Ok(Reply::Duplicate)
        );
        assert_eq!(state, before);
        assert_err(
            &mut state,
            entry(6, 6),
            fail_log(token, Failure::InvalidInput),
            ApplyError::FailureConflict,
        );
        assert_err(
            &mut state,
            entry(6, 6),
            complete_log(token, true, 0.5),
            ApplyError::JobTerminal,
        );
        let before = state.clone();
        assert_eq!(state.apply(entry(6, 6), ack_log()), Ok(Reply::Duplicate));
        assert_eq!(state, before);
    }

    #[test]
    fn fail_rejects_invalid_states_and_missing_jobs() {
        let mut pending = pending_with("hash");
        assert_err(
            &mut pending,
            entry(1, 1),
            fail_log(lease(1, 1), Failure::BadPath),
            ApplyError::InvalidTransition,
        );
        let mut missing = StateMachine::new();
        assert_err(
            &mut missing,
            entry(1, 1),
            fail_log(lease(1, 1), Failure::BadPath),
            ApplyError::NotFound,
        );
    }

    #[test]
    fn ack_callback_needs_awaiting_state() {
        let mut pending = pending_with("hash");
        assert_err(
            &mut pending,
            entry(1, 1),
            ack_log(),
            ApplyError::InvalidTransition,
        );
        let mut leased_state = leased(1, 1);
        assert_err(
            &mut leased_state,
            entry(1, 1),
            ack_log(),
            ApplyError::InvalidTransition,
        );
        let mut missing = StateMachine::new();
        assert_err(&mut missing, entry(1, 1), ack_log(), ApplyError::NotFound);
    }

    #[test]
    fn duplicate_submit_preserves_later_phase() {
        let mut leased_state = leased(1, 1);
        let before = leased_state.clone();
        assert_eq!(
            leased_state.apply(entry(9, 9), submit_log("hash")),
            Ok(Reply::Duplicate)
        );
        assert_eq!(leased_state, before);

        let mut done = leased(1, 1);
        assert_eq!(
            done.apply(entry(2, 2), complete_log(lease(1, 1), true, 0.5)),
            Ok(Reply::Transitioned)
        );
        assert_eq!(done.apply(entry(2, 2), ack_log()), Ok(Reply::Transitioned));
        let before = done.clone();
        assert_eq!(
            done.apply(entry(9, 9), submit_log("hash")),
            Ok(Reply::Duplicate)
        );
        assert_eq!(done, before);
    }

    #[test]
    fn claim_rejects_awaiting_and_terminal_jobs() {
        let mut awaiting = leased(1, 1);
        assert_eq!(
            awaiting.apply(entry(2, 2), complete_log(lease(1, 1), true, 0.5)),
            Ok(Reply::Transitioned)
        );
        assert_err(
            &mut awaiting,
            entry(3, 3),
            claim_log(Some(lease(1, 1)), 0),
            ApplyError::JobTerminal,
        );
        assert_eq!(
            awaiting.apply(entry(2, 2), ack_log()),
            Ok(Reply::Transitioned)
        );
        assert_err(
            &mut awaiting,
            entry(3, 3),
            claim_log(Some(lease(1, 1)), 0),
            ApplyError::JobTerminal,
        );

        let mut failed = leased(1, 1);
        assert_eq!(
            failed.apply(entry(2, 2), fail_log(lease(1, 1), Failure::RetryExhausted)),
            Ok(Reply::Transitioned)
        );
        assert_err(
            &mut failed,
            entry(3, 3),
            claim_log(Some(lease(1, 1)), 0),
            ApplyError::JobTerminal,
        );
        assert_eq!(
            failed.apply(entry(2, 2), ack_log()),
            Ok(Reply::Transitioned)
        );
        assert_err(
            &mut failed,
            entry(3, 3),
            claim_log(Some(lease(1, 1)), 0),
            ApplyError::JobTerminal,
        );
    }
}
