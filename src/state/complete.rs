use super::{JobPhase, StateMachine};
use crate::error::ApplyError;
use crate::types::command::CompleteJob;
use crate::types::outcome::{Outcome, Reply};

/// completes a leased job or dedups a matching terminal result.
///
/// # Errors
/// returns not found, invalid transition, stale lease, result conflict, or job terminal without changing state.
pub(super) fn apply(state: &mut StateMachine, cmd: &CompleteJob) -> Result<Reply, ApplyError> {
    let shell = state
        .jobs
        .get_mut(&cmd.job_id)
        .ok_or(ApplyError::NotFound)?;

    let (reply, next) = match &shell.phase {
        JobPhase::Pending => return Err(ApplyError::InvalidTransition),
        JobPhase::Leased { token, .. } => {
            if *token != cmd.token {
                return Err(ApplyError::StaleLease);
            }
            (
                Reply::Transitioned,
                Some(JobPhase::AwaitingAck(Outcome::Success(cmd.result))),
            )
        }
        JobPhase::AwaitingAck(Outcome::Success(stored)) | JobPhase::Done(stored) => {
            if *stored == cmd.result {
                (Reply::Duplicate, None)
            } else {
                return Err(ApplyError::ResultConflict);
            }
        }
        JobPhase::AwaitingAck(Outcome::Failure(_)) | JobPhase::Failed(_) => {
            return Err(ApplyError::JobTerminal);
        }
    };

    if let Some(phase) = next {
        shell.phase = phase;
    }
    Ok(reply)
}
