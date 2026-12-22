use super::{JobPhase, Shell, StateMachine};
use crate::error::ApplyError;
use crate::id::RequestId;
use crate::types::command::SubmitJob;
use crate::types::entry::EntryContext;
use crate::types::outcome::Reply;
use std::collections::btree_map::Entry;

/// creates a pending job or dedups an existing job with the same payload hash.
///
/// # Errors
/// returns an idempotency conflict when the job id already has a different payload hash.
pub(super) fn apply(
    state: &mut StateMachine,
    entry: EntryContext,
    cmd: SubmitJob,
) -> Result<Reply, ApplyError> {
    let SubmitJob {
        job_id,
        incident_id,
        payload_hash,
        photo_path,
        trace_id,
    } = cmd;

    match state.jobs.entry(job_id) {
        Entry::Vacant(slot) => {
            slot.insert(Shell {
                incident_id,
                request_id: RequestId::from(entry.log_index()),
                path: photo_path,
                payload_hash,
                phase: JobPhase::Pending,
                cut_k: None,
                trace_id,
            });
            Ok(Reply::Created)
        }
        Entry::Occupied(slot) => {
            if slot.get().payload_hash != payload_hash {
                return Err(ApplyError::IdempotencyConflict);
            }
            Ok(Reply::Duplicate)
        }
    }
}
