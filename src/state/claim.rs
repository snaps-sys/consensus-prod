use super::{JobPhase, StateMachine};
use crate::error::ApplyError;
use crate::types::command::ClaimJob;
use crate::types::entry::{EntryContext, LeaseToken};
use crate::types::outcome::Reply;

/// claims a pending job or replaces a lower-term lease.
///
/// # Errors
/// returns not found, stale term, lease conflict, or job terminal without changing state.
pub(super) fn apply(
    state: &mut StateMachine,
    entry: EntryContext,
    cmd: &ClaimJob,
) -> Result<Reply, ApplyError> {
    let shell = state
        .jobs
        .get_mut(&cmd.job_id)
        .ok_or(ApplyError::NotFound)?;

    let (reply, next) = match &shell.phase {
        JobPhase::Pending => {
            if cmd.expected_lease_token.is_some() {
                return Err(ApplyError::LeaseConflict);
            }
            (
                Reply::Transitioned,
                Some(JobPhase::Leased {
                    token: LeaseToken::from(entry),
                    workers: cmd.workers,
                    cut_k: cmd.cut_k,
                }),
            )
        }
        JobPhase::Leased { token, .. } => {
            if entry.term() < token.term {
                return Err(ApplyError::StaleTerm);
            }
            if entry.term() == token.term {
                return Err(ApplyError::LeaseConflict);
            }
            match cmd.expected_lease_token {
                Some(expected) if expected == *token => (
                    Reply::Transitioned,
                    Some(JobPhase::Leased {
                        token: LeaseToken::from(entry),
                        workers: cmd.workers,
                        cut_k: cmd.cut_k,
                    }),
                ),
                _ => return Err(ApplyError::LeaseConflict),
            }
        }
        JobPhase::AwaitingAck(_) | JobPhase::Done(_) | JobPhase::Failed(_) => {
            return Err(ApplyError::JobTerminal);
        }
    };

    if let Some(phase) = next {
        shell.phase = phase;
        shell.cut_k = Some(cmd.cut_k);
    }
    Ok(reply)
}
