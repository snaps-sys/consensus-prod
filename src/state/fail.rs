use super::{JobPhase, StateMachine};
use crate::error::ApplyError;
use crate::types::command::FailJob;
use crate::types::outcome::{Outcome, Reply};

/// fails a leased job or dedups a matching terminal failure.
///
/// # Errors
/// returns not found, invalid transition, stale lease, failure conflict, or job terminal without changing state.
pub(super) fn apply(state: &mut StateMachine, cmd: FailJob) -> Result<Reply, ApplyError> {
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
                Some(JobPhase::AwaitingAck(Outcome::Failure(cmd.fail_reason))),
            )
        }
        JobPhase::AwaitingAck(Outcome::Failure(stored)) | JobPhase::Failed(stored) => {
            if *stored == cmd.fail_reason {
                (Reply::Duplicate, None)
            } else {
                return Err(ApplyError::FailureConflict);
            }
        }
        JobPhase::AwaitingAck(Outcome::Success(_)) | JobPhase::Done(_) => {
            return Err(ApplyError::JobTerminal);
        }
    };

    if let Some(phase) = next {
        shell.phase = phase;
    }
    Ok(reply)
}
