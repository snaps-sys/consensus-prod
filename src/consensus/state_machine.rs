use super::{
    SM_JOBS_TABLE, SM_META_TABLE, SM_SNAPSHOT_TABLE, TypeConfig, db_err, decode_json, encode_json,
    entry_context, read_opt_json, run_blocking,
};
use crate::id::JobId;
use crate::state::{Log, Shell, StateMachine};
use futures_util::TryStreamExt;
use openraft::OptionalSend;
use openraft::alias::{LogIdOf, MembershipOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::entry::EntryPayload;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use redb::{Database, ReadableDatabase, ReadableTable};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::watch;

const LAST_APPLIED_KEY: &str = "last_applied";
const MEMBERSHIP_KEY: &str = "membership";
const REVISION_KEY: &str = "revision";
const SNAPSHOT_KEY: &str = "current";
const SNAPSHOT_LAST_LOG_ID_KEY: &str = "last_log_id";

/// durable `redb`-backed state machine store with an in-memory read mirror.
#[derive(Clone)]
pub struct StateMachineStore {
    db: Arc<Database>,
    inner: Arc<Mutex<StateMachineInner>>,
    applied_tx: watch::Sender<u64>,
}

#[derive(Default)]
struct StateMachineInner {
    last_applied: Option<LogIdOf<TypeConfig>>,
    membership: StoredMembershipOf<TypeConfig>,
    state: StateMachine,
    current_snapshot: Option<SnapshotOf<TypeConfig, StateMachine>>,
    revision: u64,
}

#[derive(Serialize, Deserialize)]
struct StoredSnapshot {
    meta: SnapshotMetaOf<TypeConfig>,
    snapshot: StateMachine,
}

#[derive(Deserialize)]
struct SnapshotMetaOnly {
    meta: SnapshotMetaOf<TypeConfig>,
}

fn read_snapshot_last_log_id(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
) -> io::Result<Option<LogIdOf<TypeConfig>>> {
    if let Some(last_log_id) =
        read_opt_json::<LogIdOf<TypeConfig>>(table, SNAPSHOT_LAST_LOG_ID_KEY)?
    {
        return Ok(Some(last_log_id));
    }
    Ok(read_opt_json::<SnapshotMetaOnly>(table, SNAPSHOT_KEY)?.and_then(|s| s.meta.last_log_id))
}

fn entry_trace_meta(
    payload: &EntryPayload<Log, MembershipOf<TypeConfig>>,
) -> (&'static str, Option<String>) {
    match payload {
        EntryPayload::Blank => ("blank", None),
        EntryPayload::Membership(_) => ("membership", None),
        EntryPayload::Normal(log) => (log.kind(), Some(log.job_id().get().to_owned())),
    }
}

fn job_key_for_log(payload: &EntryPayload<Log, MembershipOf<TypeConfig>>) -> Option<JobId> {
    match payload {
        EntryPayload::Normal(log) => Some(log.job_id().clone()),
        EntryPayload::Blank | EntryPayload::Membership(_) => None,
    }
}

impl StateMachineStore {
    pub(crate) fn open(db: Arc<Database>) -> io::Result<Self> {
        let read_txn = db.begin_read().map_err(db_err)?;
        let meta = read_txn.open_table(SM_META_TABLE).map_err(db_err)?;
        let jobs_table = read_txn.open_table(SM_JOBS_TABLE).map_err(db_err)?;
        let snap_table = read_txn.open_table(SM_SNAPSHOT_TABLE).map_err(db_err)?;

        let last_applied: Option<LogIdOf<TypeConfig>> = read_opt_json(&meta, LAST_APPLIED_KEY)?;
        let membership: StoredMembershipOf<TypeConfig> =
            read_opt_json(&meta, MEMBERSHIP_KEY)?.unwrap_or_default();
        let revision: u64 = read_opt_json(&meta, REVISION_KEY)?.unwrap_or(0);
        let current_snapshot: Option<SnapshotOf<TypeConfig, StateMachine>> =
            read_opt_json::<StoredSnapshot>(&snap_table, SNAPSHOT_KEY)?.map(|stored| SnapshotOf::<
                TypeConfig,
                StateMachine,
            > {
                meta: stored.meta,
                snapshot: stored.snapshot,
            });

        let mut jobs = BTreeMap::new();
        for item in jobs_table.iter().map_err(db_err)? {
            let (key, value) = item.map_err(db_err)?;
            let job_id = JobId::new(key.value().to_owned())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "empty job id key"))?;
            let shell: Shell = decode_json(value.value())?;
            jobs.insert(job_id, shell);
        }

        let inner = StateMachineInner {
            last_applied,
            membership,
            state: StateMachine::from_jobs(jobs),
            current_snapshot,
            revision,
        };
        Ok(Self {
            db,
            inner: Arc::new(Mutex::new(inner)),
            applied_tx: watch::channel(revision).0,
        })
    }

    fn lock(&self) -> io::Result<MutexGuard<'_, StateMachineInner>> {
        self.inner
            .lock()
            .map_err(|_| io::Error::other("state machine lock poisoned"))
    }

    /// # Errors
    /// returns an io error when the state machine lock is poisoned.
    pub fn state(&self) -> io::Result<StateMachine> {
        Ok(self.lock()?.state.clone())
    }

    /// runs a read-only callback against the current job state without cloning it.
    ///
    /// # Errors
    /// returns an io error when the state machine lock is poisoned.
    pub fn with_state<R>(&self, f: impl FnOnce(&StateMachine) -> R) -> io::Result<R> {
        let inner = self.lock()?;
        Ok(f(&inner.state))
    }

    /// # Errors
    /// returns an io error when the state machine lock is poisoned.
    pub fn job(&self, job_id: &JobId) -> io::Result<Option<Shell>> {
        let inner = self.lock()?;
        Ok(inner.state.get(job_id).cloned())
    }

    /// returns a receiver that changes after each applied entry or installed snapshot.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.applied_tx.subscribe()
    }

    /// stages only jobs touched by `batch` so `apply` stays O(|batch|) instead of cloning the full map.
    fn stage_batch(&self, batch: &[EntryResponder<TypeConfig>]) -> io::Result<StagedBatch> {
        let inner = self.lock()?;
        let mut staged_jobs = BTreeMap::new();
        for (entry, _) in batch {
            if let Some(job_id) = job_key_for_log(&entry.payload)
                && !staged_jobs.contains_key(&job_id)
                && let Some(shell) = inner.state.get(&job_id)
            {
                staged_jobs.insert(job_id, shell.clone());
            }
        }
        Ok(StagedBatch {
            state: StateMachine::from_jobs(staged_jobs),
            last_applied: inner.last_applied,
            membership: inner.membership.clone(),
            revision: inner.revision,
        })
    }
}

struct StagedBatch {
    state: StateMachine,
    last_applied: Option<LogIdOf<TypeConfig>>,
    membership: StoredMembershipOf<TypeConfig>,
    revision: u64,
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachineStore {
    type SnapshotData = StateMachine;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<TypeConfig, Self::SnapshotData>, io::Error> {
        let (last_applied, membership, state) = {
            let inner = self.lock()?;
            (
                inner.last_applied,
                inner.membership.clone(),
                inner.state.clone(),
            )
        };
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: last_applied,
            last_membership: membership,
        };
        let snapshot = SnapshotOf::<TypeConfig, Self::SnapshotData> {
            meta,
            snapshot: state,
        };
        let encoded = encode_json(&StoredSnapshot {
            meta: snapshot.meta.clone(),
            snapshot: snapshot.snapshot.clone(),
        })?;
        let new_last_log_id = snapshot.meta.last_log_id;
        let encoded_last_log_id = new_last_log_id.as_ref().map(encode_json).transpose()?;
        let db = Arc::clone(&self.db);
        let written = run_blocking(move || {
            let write_txn = db.begin_write().map_err(db_err)?;
            let updated = {
                let mut table = write_txn.open_table(SM_SNAPSHOT_TABLE).map_err(db_err)?;
                let existing = read_snapshot_last_log_id(&table)?;
                if new_last_log_id >= existing {
                    table
                        .insert(SNAPSHOT_KEY, encoded.as_slice())
                        .map_err(db_err)?;
                    match encoded_last_log_id {
                        Some(bytes) => {
                            table
                                .insert(SNAPSHOT_LAST_LOG_ID_KEY, bytes.as_slice())
                                .map_err(db_err)?;
                        }
                        None => {
                            table.remove(SNAPSHOT_LAST_LOG_ID_KEY).map_err(db_err)?;
                        }
                    }
                    true
                } else {
                    false
                }
            };
            write_txn.commit().map_err(db_err)?;
            Ok(updated)
        })
        .await?;
        if written {
            let mut inner = self.lock()?;
            let existing = inner
                .current_snapshot
                .as_ref()
                .and_then(|stored| stored.meta.last_log_id);
            if new_last_log_id >= existing {
                inner.current_snapshot = Some(snapshot.clone());
            }
        }
        Ok(snapshot)
    }
}

struct TraceRecord {
    log_index: u64,
    log_term: u64,
    kind: &'static str,
    job_id: Option<String>,
    result: &'static str,
    revision: u64,
}

async fn persist_apply_batch(
    db: Arc<Database>,
    dirty_ids: &BTreeSet<JobId>,
    staged_state: &StateMachine,
    last_applied: Option<&LogIdOf<TypeConfig>>,
    membership: &StoredMembershipOf<TypeConfig>,
    revision: u64,
) -> io::Result<()> {
    let mut dirty_jobs = Vec::with_capacity(dirty_ids.len());
    for job_id in dirty_ids {
        if let Some(shell) = staged_state.get(job_id) {
            dirty_jobs.push((job_id.get().to_owned(), encode_json(shell)?));
        }
    }
    let encoded_applied = last_applied.map(encode_json).transpose()?;
    let encoded_membership = encode_json(membership)?;
    let encoded_revision = encode_json(&revision)?;

    run_blocking(move || {
        let write_txn = db.begin_write().map_err(db_err)?;
        {
            let mut jobs = write_txn.open_table(SM_JOBS_TABLE).map_err(db_err)?;
            for (key, bytes) in dirty_jobs {
                jobs.insert(key.as_str(), bytes.as_slice())
                    .map_err(db_err)?;
            }
            let mut meta = write_txn.open_table(SM_META_TABLE).map_err(db_err)?;
            if let Some(bytes) = encoded_applied {
                meta.insert(LAST_APPLIED_KEY, bytes.as_slice())
                    .map_err(db_err)?;
            }
            meta.insert(MEMBERSHIP_KEY, encoded_membership.as_slice())
                .map_err(db_err)?;
            meta.insert(REVISION_KEY, encoded_revision.as_slice())
                .map_err(db_err)?;
        }
        write_txn.commit().map_err(db_err)
    })
    .await
}

impl RaftStateMachine<TypeConfig> for StateMachineStore {
    type SnapshotData = StateMachine;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>), io::Error> {
        let inner = self.lock()?;
        Ok((inner.last_applied, inner.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures_util::Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut batch = Vec::new();
        while let Some(item) = entries.try_next().await? {
            batch.push(item);
        }
        if batch.is_empty() {
            return Ok(());
        }

        let StagedBatch {
            state: mut staged_state,
            mut last_applied,
            mut membership,
            mut revision,
        } = self.stage_batch(&batch)?;
        let trace_enabled = crate::trace::enabled();
        let mut dirty_ids = BTreeSet::new();
        let mut replies = Vec::with_capacity(batch.len());
        let mut traces = Vec::new();

        for (entry, responder) in batch {
            let log_id = entry.log_id;
            let payload = entry.payload;
            let trace_meta = trace_enabled.then(|| entry_trace_meta(&payload));
            let maybe_job_id = job_key_for_log(&payload);
            let response = match payload {
                EntryPayload::Blank => None,
                EntryPayload::Membership(new_membership) => {
                    membership =
                        StoredMembershipOf::<TypeConfig>::new(Some(log_id), new_membership);
                    None
                }
                EntryPayload::Normal(log) => {
                    let result =
                        entry_context(log_id).and_then(|context| staged_state.apply(context, log));
                    if result.is_ok()
                        && let Some(job_id) = maybe_job_id
                    {
                        dirty_ids.insert(job_id);
                    }
                    Some(result)
                }
            };
            // committed entries stay applied even when the job transition rejects them
            last_applied = Some(log_id);
            revision += 1;
            if let Some((kind, job_id)) = trace_meta {
                let result = match &response {
                    None => "none",
                    Some(Ok(_)) => "ok",
                    Some(Err(_)) => "err",
                };
                traces.push(TraceRecord {
                    log_index: log_id.index,
                    log_term: log_id.committed_leader_id().term,
                    kind,
                    job_id,
                    result,
                    revision,
                });
            }
            replies.push((responder, response));
        }

        let db = Arc::clone(&self.db);
        persist_apply_batch(
            db,
            &dirty_ids,
            &staged_state,
            last_applied.as_ref(),
            &membership,
            revision,
        )
        .await?;

        {
            let mut inner = self.lock()?;
            for job_id in dirty_ids {
                if let Some(shell) = staged_state.get(&job_id) {
                    inner.state.insert(job_id, shell.clone());
                }
            }
            inner.last_applied = last_applied;
            inner.membership = membership;
            inner.revision = revision;
        }
        self.applied_tx.send_replace(revision);
        for trace in traces {
            crate::trace::apply(
                trace.log_index,
                trace.log_term,
                trace.kind,
                trace.job_id.as_deref(),
                trace.result,
                trace.revision,
            );
        }
        for (responder, response) in replies {
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let next_revision = self.lock()?.revision + 1;
        let full_snapshot = SnapshotOf::<TypeConfig, Self::SnapshotData> {
            meta: meta.clone(),
            snapshot: snapshot.clone(),
        };
        let mut encoded_jobs = Vec::new();
        for (job_id, shell) in snapshot.jobs() {
            encoded_jobs.push((job_id.get().to_owned(), encode_json(shell)?));
        }
        let encoded_applied = meta.last_log_id.as_ref().map(encode_json).transpose()?;
        let encoded_membership = encode_json(&meta.last_membership)?;
        let encoded_revision = encode_json(&next_revision)?;
        let encoded_snapshot = encode_json(&StoredSnapshot {
            meta: full_snapshot.meta.clone(),
            snapshot: full_snapshot.snapshot.clone(),
        })?;

        let db = Arc::clone(&self.db);
        run_blocking(move || {
            let write_txn = db.begin_write().map_err(db_err)?;
            {
                let mut jobs = write_txn.open_table(SM_JOBS_TABLE).map_err(db_err)?;
                jobs.retain(|_, _| false).map_err(db_err)?;
                for (key, bytes) in encoded_jobs {
                    jobs.insert(key.as_str(), bytes.as_slice())
                        .map_err(db_err)?;
                }
                let mut meta_table = write_txn.open_table(SM_META_TABLE).map_err(db_err)?;
                match encoded_applied.as_deref() {
                    Some(bytes) => {
                        meta_table.insert(LAST_APPLIED_KEY, bytes).map_err(db_err)?;
                    }
                    None => {
                        meta_table.remove(LAST_APPLIED_KEY).map_err(db_err)?;
                    }
                }
                meta_table
                    .insert(MEMBERSHIP_KEY, encoded_membership.as_slice())
                    .map_err(db_err)?;
                meta_table
                    .insert(REVISION_KEY, encoded_revision.as_slice())
                    .map_err(db_err)?;
                let mut snap_table = write_txn.open_table(SM_SNAPSHOT_TABLE).map_err(db_err)?;
                snap_table
                    .insert(SNAPSHOT_KEY, encoded_snapshot.as_slice())
                    .map_err(db_err)?;
                match encoded_applied.as_deref() {
                    Some(bytes) => {
                        snap_table
                            .insert(SNAPSHOT_LAST_LOG_ID_KEY, bytes)
                            .map_err(db_err)?;
                    }
                    None => {
                        snap_table
                            .remove(SNAPSHOT_LAST_LOG_ID_KEY)
                            .map_err(db_err)?;
                    }
                }
            }
            write_txn.commit().map_err(db_err)
        })
        .await?;

        {
            let mut inner = self.lock()?;
            inner.state = snapshot;
            inner.last_applied = meta.last_log_id;
            inner.membership = meta.last_membership.clone();
            inner.current_snapshot = Some(full_snapshot);
            inner.revision = next_revision;
        }
        self.applied_tx.send_replace(next_revision);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<TypeConfig, Self::SnapshotData>>, io::Error> {
        Ok(self.lock()?.current_snapshot.clone())
    }
}
