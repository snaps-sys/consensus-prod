mod common;

use common::TempDb;
use consensus_rs::consensus::{LogStore, StateMachineStore, TypeConfig, open_stores};
use consensus_rs::id::{IncidentId, JobId};
use consensus_rs::state::{JobPhase, Log};
use consensus_rs::types::command::SubmitJob;
use openraft::alias::{EntryOf, LogIdOf, VoteOf};
use openraft::async_runtime::Oneshot;
use openraft::entry::EntryPayload;
use openraft::storage::{RaftLogReader, RaftLogStorage, RaftStateMachine};
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::type_config::alias::{CommittedLeaderIdOf, OneshotOf};
use openraft::vote::RaftLeaderId;
use openraft::{StorageError, Vote};
use std::path::PathBuf;

struct RedbStoreBuilder;

impl StoreBuilder<TypeConfig, LogStore, StateMachineStore, TempDb> for RedbStoreBuilder {
    async fn build(
        &self,
    ) -> Result<(TempDb, LogStore, StateMachineStore), StorageError<TypeConfig>> {
        let guard = TempDb::new("suite");
        let (log_store, sm_store) = open_stores(&guard.0).expect("open redb stores");
        Ok((guard, log_store, sm_store))
    }
}

#[tokio::test]
async fn storage_contracts() {
    Suite::test_all(RedbStoreBuilder)
        .await
        .expect("storage suite");
}

#[tokio::test]
async fn redb_stores_survive_reopen() {
    let guard = TempDb::new("restart");
    let vote: VoteOf<TypeConfig> = Vote::new_committed(2, 1);
    let log_id: LogIdOf<TypeConfig> =
        openraft::LogId::new(CommittedLeaderIdOf::<TypeConfig>::new(2, 1), 1);
    let job_id = JobId::new("inc:hash".into()).expect("job id");
    let submit = Log::SubmitJob(
        SubmitJob::new(
            job_id.clone(),
            IncidentId::new("inc".into()).expect("incident id"),
            "hash".into(),
            PathBuf::from("/tmp/photo.jpg"),
        )
        .expect("submit command"),
    );

    {
        let (mut log_store, mut sm_store) = open_stores(&guard.0).expect("open stores");
        log_store.save_vote(&vote).await.expect("save vote");
        log_store
            .save_committed(Some(log_id))
            .await
            .expect("save committed");
        let entry = EntryOf::<TypeConfig> {
            log_id,
            payload: EntryPayload::Normal(submit.clone()),
        };
        let (tx, rx) = OneshotOf::<TypeConfig>::channel();
        let callback = openraft::storage::IOFlushed::signal(tx);
        log_store
            .append([entry], callback)
            .await
            .expect("append entry");
        rx.await.expect("flushed signal").expect("flushed ok");

        let stream = futures_util::stream::iter(vec![Ok((
            EntryOf::<TypeConfig> {
                log_id,
                payload: EntryPayload::Normal(submit),
            },
            None,
        ))]);
        sm_store.apply(stream).await.expect("apply entry");
    }

    let (mut log_store, mut sm_store) = open_stores(&guard.0).expect("reopen stores");
    assert_eq!(log_store.read_vote().await.expect("read vote"), Some(vote));
    assert_eq!(
        log_store.read_committed().await.expect("read committed"),
        Some(log_id)
    );
    let entries = log_store
        .try_get_log_entries(1..=1)
        .await
        .expect("read entries");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].log_id, log_id);
    let (last_applied, _) = sm_store.applied_state().await.expect("applied state");
    assert_eq!(last_applied, Some(log_id));
    let shell = sm_store
        .job(&job_id)
        .expect("job lookup")
        .expect("job persisted");
    assert_eq!(shell.phase(), &JobPhase::Pending);
}
