use super::{JobPhase, StateMachine};
use crate::error::ApplyError;
use crate::types::command::AckCallback;
use crate::types::outcome::{Outcome, Reply};

/// acknowledges callback delivery and moves an awaiting job to its terminal state.
///
/// # Errors
/// returns not found or invalid transition without changing state.
pub(super) fn apply(state: &mut StateMachine, cmd: &AckCallback) -> Result<Reply, ApplyError> {
    let shell = state
        .jobs
        .get_mut(&cmd.job_id)
        .ok_or(ApplyError::NotFound)?;

    let (reply, next) = match &shell.phase {
        JobPhase::Pending | JobPhase::Leased { .. } => {
            return Err(ApplyError::InvalidTransition);
        }
        JobPhase::AwaitingAck(Outcome::Success(result)) => {
            (Reply::Transitioned, Some(JobPhase::Done(*result)))
        }
        JobPhase::AwaitingAck(Outcome::Failure(failure)) => {
            (Reply::Transitioned, Some(JobPhase::Failed(failure.clone())))
        }
        JobPhase::Done(_) | JobPhase::Failed(_) => (Reply::Duplicate, None),
    };

    if let Some(phase) = next {
        shell.phase = phase;
    }
    Ok(reply)
}
