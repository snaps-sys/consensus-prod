use super::{TypeConfig, entry_context};
use crate::id::JobId;
use crate::state::{Log, Shell, StateMachine};
use futures_util::TryStreamExt;
use openraft::OptionalSend;
use openraft::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::entry::EntryPayload;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::watch;

#[derive(Clone)]
pub struct StateMachineStore {
    inner: Arc<Mutex<StateMachineInner>>,
    applied_tx: watch::Sender<u64>,
}

impl Default for StateMachineStore {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(StateMachineInner::default())),
            applied_tx: watch::channel(0).0,
        }
    }
}

#[derive(Default)]
struct StateMachineInner {
    last_applied: Option<LogIdOf<TypeConfig>>,
    membership: StoredMembershipOf<TypeConfig>,
    state: StateMachine,
    current_snapshot: Option<SnapshotOf<TypeConfig, StateMachine>>,
    revision: u64,
}

impl StateMachineStore {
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
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachineStore {
    type SnapshotData = StateMachine;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<TypeConfig, Self::SnapshotData>, io::Error> {
        let mut inner = self.lock()?;
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: inner.last_applied,
            last_membership: inner.membership.clone(),
        };
        // shortcut: snapshots clone state in memory; TCP transport serializes via serde_json, snapshot persistence is still absent
        let snapshot = SnapshotOf::<TypeConfig, Self::SnapshotData> {
            meta: meta.clone(),
            snapshot: inner.state.clone(),
        };
        inner.current_snapshot = Some(snapshot.clone());
        Ok(snapshot)
    }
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
        while let Some((entry, responder)) = entries.try_next().await? {
            let log_id = entry.log_id;
            let payload = entry.payload;
            let trace_enabled = crate::trace::enabled();
            let (kind, job_id) = if trace_enabled {
                match &payload {
                    EntryPayload::Blank => ("blank", None),
                    EntryPayload::Membership(_) => ("membership", None),
                    EntryPayload::Normal(log) => match log {
                        Log::SubmitJob(cmd) => ("submit_job", Some(cmd.job_id.get().to_owned())),
                        Log::ClaimJob(cmd) => ("claim_job", Some(cmd.job_id.get().to_owned())),
                        Log::CompleteJob(cmd) => {
                            ("complete_job", Some(cmd.job_id.get().to_owned()))
                        }
                        Log::FailJob(cmd) => ("fail_job", Some(cmd.job_id.get().to_owned())),
                        Log::AckCallback(cmd) => {
                            ("ack_callback", Some(cmd.job_id.get().to_owned()))
                        }
                    },
                }
            } else {
                ("", None)
            };
            let (response, revision) = {
                let mut inner = self.lock()?;
                let response = match payload {
                    EntryPayload::Blank => None,
                    EntryPayload::Membership(membership) => {
                        inner.membership =
                            StoredMembershipOf::<TypeConfig>::new(Some(log_id), membership);
                        None
                    }
                    EntryPayload::Normal(log) => Some(
                        entry_context(log_id).and_then(|context| inner.state.apply(context, log)),
                    ),
                };
                // committed entries stay applied even when the job transition rejects them
                inner.last_applied = Some(log_id);
                inner.revision += 1;
                (response, inner.revision)
            };
            if trace_enabled {
                let result = match &response {
                    None => "none",
                    Some(Ok(_)) => "ok",
                    Some(Err(_)) => "err",
                };
                crate::trace::apply(
                    log_id.index,
                    log_id.committed_leader_id().term,
                    kind,
                    job_id.as_deref(),
                    result,
                    revision,
                );
            }
            self.applied_tx.send_replace(revision);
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
        let revision = {
            let mut inner = self.lock()?;
            inner.state = snapshot.clone();
            inner.last_applied = meta.last_log_id;
            inner.membership = meta.last_membership.clone();
            inner.current_snapshot = Some(SnapshotOf::<TypeConfig, Self::SnapshotData> {
                meta: meta.clone(),
                snapshot,
            });
            inner.revision += 1;
            inner.revision
        };
        self.applied_tx.send_replace(revision);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<TypeConfig, Self::SnapshotData>>, io::Error> {
        Ok(self.lock()?.current_snapshot.clone())
    }
}
