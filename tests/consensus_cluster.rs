mod common;

use common::TempDb;
use consensus_rs::consensus::{NodeRegistry, Raft, StateMachineStore, TypeConfig, open_stores};
use consensus_rs::id::{IncidentId, JobId};
use consensus_rs::state::{JobPhase, Log};
use consensus_rs::types::{
    command::{AckCallback, ClaimJob, CompleteJob, SubmitJob},
    entry::{KCut, LeaseToken, Workers},
    outcome::{InferenceResult, Reply},
};
use openraft::Config;
use openraft::raft::ClientWriteResponse;
use std::collections::BTreeSet;
use std::num::NonZeroU16;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

const NODE_IDS: [u64; 3] = [1, 2, 3];
const TIMEOUT: Duration = Duration::from_secs(5);

fn job_id() -> JobId {
    JobId::new("incident:hash".into()).expect("job id")
}

fn submit_log() -> Log {
    Log::SubmitJob(
        SubmitJob::new(
            job_id(),
            IncidentId::new("incident".into()).expect("incident id"),
            "hash".into(),
            PathBuf::from("/tmp/photo.jpg"),
        )
        .expect("submit command"),
    )
}

fn claim_log() -> Log {
    Log::ClaimJob(
        ClaimJob::new(
            job_id(),
            None,
            Workers::new(Some(NonZeroU16::new(1).expect("worker id")), None),
            KCut::new(0),
        )
        .expect("claim command"),
    )
}

async fn write(raft: &Raft, log: Log) -> ClientWriteResponse<TypeConfig> {
    raft.client_write(log).await.expect("raft write")
}

async fn wait_for_leader(nodes: &[Raft]) -> usize {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Some(index) = nodes.iter().position(Raft::is_leader) {
                return index;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("leader elected")
}

async fn wait_for_done(stores: &[StateMachineStore], expected: &JobPhase) {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let replicated = stores.iter().all(|store| {
                store
                    .state()
                    .expect("job state")
                    .get(&job_id())
                    .is_some_and(|shell| shell.phase() == expected)
            });
            if replicated {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("state replicated to all nodes");
}

#[tokio::test]
async fn three_node_cluster_commits_job_to_done() {
    let config = Arc::new(
        Config {
            heartbeat_interval: 30,
            election_timeout_min: 100,
            election_timeout_max: 200,
            enable_pre_vote: Some(true),
            ..Config::default()
        }
        .validate()
        .expect("raft config"),
    );
    let registry = NodeRegistry::default();
    let mut nodes = Vec::new();
    let mut stores = Vec::new();

    let mut _dbs = Vec::new();
    for node_id in NODE_IDS {
        let db = TempDb::new(&format!("cluster-{node_id}"));
        let (log_store, store) = open_stores(&db.0).expect("open stores");
        _dbs.push(db);
        let raft = Raft::build(
            node_id,
            config.clone(),
            registry.factory(),
            log_store,
            store.clone(),
        )
        .await
        .expect("build raft node");
        stores.push(store);
        nodes.push(raft);
    }
    for (node_id, raft) in NODE_IDS.into_iter().zip(&nodes) {
        registry
            .insert(node_id, raft.clone())
            .expect("register node");
    }
    for raft in &nodes {
        raft.run();
    }

    nodes[0]
        .initialize(BTreeSet::from(NODE_IDS))
        .await
        .expect("initialize cluster");

    let leader_index = wait_for_leader(&nodes).await;
    let leader = &nodes[leader_index];
    let applied = stores[leader_index].subscribe();
    assert_eq!(
        write(leader, submit_log()).await.data,
        Some(Ok(Reply::Created))
    );
    assert!(applied.has_changed().expect("sender alive"));

    let claim = write(leader, claim_log()).await;
    assert_eq!(claim.data, Some(Ok(Reply::Transitioned)));
    let token = LeaseToken::try_from(claim.log_id).expect("lease token");

    let result = InferenceResult::new(true, 90).expect("inference result");
    assert_eq!(
        write(
            leader,
            Log::CompleteJob(CompleteJob::new(job_id(), token, result))
        )
        .await
        .data,
        Some(Ok(Reply::Transitioned))
    );
    assert_eq!(
        write(leader, Log::AckCallback(AckCallback::new(job_id())))
            .await
            .data,
        Some(Ok(Reply::Transitioned))
    );

    let expected = JobPhase::Done(result);
    wait_for_done(&stores, &expected).await;
    for node in &nodes {
        node.shutdown().await.expect("shutdown node");
    }
}
