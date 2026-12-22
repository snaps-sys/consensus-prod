mod common;

use common::TempDb;
use consensus_rs::consensus::{
    Raft, StateMachineStore, TcpNetworkFactory, TcpRpcServer, open_stores,
};
use consensus_rs::coordinator::CoordinatorService;
use consensus_rs::coordinator::v1::coordinator_server::Coordinator;
use consensus_rs::coordinator::v1::{GetJobRequest, SubmitJobRequest};
use consensus_rs::state::Log;
use consensus_rs::types::command::{AckCallback, ClaimJob, CompleteJob, FailJob};
use consensus_rs::types::entry::{KCut, LeaseToken, Workers};
use consensus_rs::types::outcome::{Failure, InferenceResult, Reply};
use openraft::Config;
use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tonic::Request;

const NODE_IDS: [u64; 3] = [1, 2, 3];
const TIMEOUT: Duration = Duration::from_secs(10);

fn free_addr() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local address")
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

async fn wait_for_job(stores: &[StateMachineStore], job_id: &str) {
    let job_id = consensus_rs::id::JobId::new(job_id.into()).expect("job id");
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let replicated = stores
                .iter()
                .all(|store| store.job(&job_id).expect("job state").is_some());
            if replicated {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("job replicated");
}

#[tokio::test]
async fn coordinator_and_tcp_raft_cluster_accept_job() {
    let config = Arc::new(
        Config {
            heartbeat_interval: 50,
            election_timeout_min: 200,
            election_timeout_max: 400,
            enable_pre_vote: Some(true),
            ..Config::default()
        }
        .validate()
        .expect("raft config"),
    );
    let addresses: HashMap<u64, SocketAddr> =
        NODE_IDS.into_iter().map(|id| (id, free_addr())).collect();
    let mut nodes = Vec::new();
    let mut stores = Vec::new();
    let mut rpc_tasks: Vec<JoinHandle<()>> = Vec::new();
    let mut _dbs = Vec::new();
    for node_id in NODE_IDS {
        let db = TempDb::new(&format!("coord-{node_id}"));
        let (log_store, store) = open_stores(&db.0).expect("open stores");
        _dbs.push(db);
        let network =
            TcpNetworkFactory::new(addresses.iter().map(|(&id, addr)| (id, addr.to_string())));
        let raft = Raft::build(node_id, config.clone(), network, log_store, store.clone())
            .await
            .expect("build raft node");
        let rpc_server = TcpRpcServer::bind(addresses[&node_id], raft.clone())
            .await
            .expect("bind rpc server");
        rpc_tasks.push(tokio::spawn(
            rpc_server.run(tokio_util::sync::CancellationToken::new()),
        ));
        stores.push(store);
        nodes.push(raft);
    }
    for raft in &nodes {
        raft.run();
    }
    nodes[0]
        .initialize(BTreeSet::from(NODE_IDS))
        .await
        .expect("initialize cluster");
    let leader_index = wait_for_leader(&nodes).await;
    let leader = nodes[leader_index].clone();

    let hints: HashMap<u64, String> = NODE_IDS
        .into_iter()
        .map(|id| (id, format!("node-{id}")))
        .collect();
    let hints = Arc::new(hints);
    let services: Vec<CoordinatorService> = NODE_IDS
        .into_iter()
        .zip(&nodes)
        .zip(&stores)
        .map(|((_, raft), store)| {
            CoordinatorService::new(raft.clone(), store.clone(), Arc::clone(&hints))
        })
        .collect();

    let follower_index = (0..NODE_IDS.len())
        .find(|&index| index != leader_index)
        .expect("follower");
    let request = || SubmitJobRequest {
        job_id: "incident:hash".into(),
        incident_id: "incident".into(),
        photo_path: "/tmp/photo.png".into(),
        trace_id: "trace-123".into(),
    };
    let rejected = services[follower_index]
        .submit_job(Request::new(request()))
        .await
        .expect("follower response")
        .into_inner();
    assert!(!rejected.accepted);
    assert_eq!(
        rejected.leader_hint,
        format!("node-{}", NODE_IDS[leader_index])
    );

    let accepted = services[leader_index]
        .submit_job(Request::new(request()))
        .await
        .expect("leader response")
        .into_inner();
    assert!(accepted.accepted);
    assert!(accepted.leader_hint.is_empty());
    wait_for_job(&stores, "incident:hash").await;

    let duplicate = services[leader_index]
        .submit_job(Request::new(request()))
        .await
        .expect("duplicate response")
        .into_inner();
    assert!(duplicate.accepted);

    let pending = services[leader_index]
        .get_job(Request::new(GetJobRequest {
            job_id: "incident:hash".into(),
        }))
        .await
        .expect("get pending job")
        .into_inner();
    assert_eq!(pending.state, "PENDING");
    assert_ne!(pending.request_id, 0);
    assert_eq!(pending.cut_k, 0);

    let job_id = consensus_rs::id::JobId::new("incident:hash".into()).expect("job id");
    assert_eq!(
        stores[leader_index]
            .job(&job_id)
            .expect("job lookup")
            .expect("job present")
            .trace_id(),
        Some("trace-123")
    );
    let two_workers = Workers::new(
        Some(NonZeroU16::new(1).expect("worker id")),
        Some(NonZeroU16::new(2).expect("worker id")),
    );
    let claim = leader
        .client_write(Log::ClaimJob(
            ClaimJob::new(job_id.clone(), None, two_workers, KCut::new(3)).expect("claim command"),
        ))
        .await
        .expect("claim write");
    assert_eq!(claim.data, Some(Ok(Reply::Transitioned)));
    let token = LeaseToken::try_from(claim.log_id).expect("lease token");
    let leased = services[leader_index]
        .get_job(Request::new(GetJobRequest {
            job_id: "incident:hash".into(),
        }))
        .await
        .expect("get leased job")
        .into_inner();
    assert_eq!(leased.state, "LEASED");
    assert_eq!(leased.cut_k, 3);

    let result = InferenceResult::new(true, 90).expect("result");
    assert_eq!(
        leader
            .client_write(Log::CompleteJob(CompleteJob::new(
                job_id.clone(),
                token,
                result,
            )))
            .await
            .expect("complete write")
            .data,
        Some(Ok(Reply::Transitioned))
    );
    let awaiting = services[leader_index]
        .get_job(Request::new(GetJobRequest {
            job_id: "incident:hash".into(),
        }))
        .await
        .expect("get awaiting job")
        .into_inner();
    assert_eq!(awaiting.state, "AWAITING_ACK");
    assert!(awaiting.label);
    assert_eq!(awaiting.confidence, 90);
    assert_eq!(awaiting.cut_k, 3);

    assert_eq!(
        leader
            .client_write(Log::AckCallback(AckCallback::new(job_id)))
            .await
            .expect("ack write")
            .data,
        Some(Ok(Reply::Transitioned))
    );
    let done = services[leader_index]
        .get_job(Request::new(GetJobRequest {
            job_id: "incident:hash".into(),
        }))
        .await
        .expect("get done job")
        .into_inner();
    assert_eq!(done.state, "DONE");
    assert!(done.label);
    assert_eq!(done.confidence, 90);
    assert_eq!(done.cut_k, 3);
    assert_eq!(done.request_id, pending.request_id);

    let failed_request = SubmitJobRequest {
        job_id: "incident:hash-failed".into(),
        ..request()
    };
    let accepted = services[leader_index]
        .submit_job(Request::new(failed_request))
        .await
        .expect("failed job submit response")
        .into_inner();
    assert!(accepted.accepted);
    wait_for_job(&stores, "incident:hash-failed").await;
    let failed_job_id =
        consensus_rs::id::JobId::new("incident:hash-failed".into()).expect("failed job id");
    let failed_claim = leader
        .client_write(Log::ClaimJob(
            ClaimJob::new(failed_job_id.clone(), None, two_workers, KCut::new(3))
                .expect("failed claim command"),
        ))
        .await
        .expect("failed claim write");
    assert_eq!(failed_claim.data, Some(Ok(Reply::Transitioned)));
    let failed_token = LeaseToken::try_from(failed_claim.log_id).expect("failed lease token");
    assert_eq!(
        leader
            .client_write(Log::FailJob(FailJob::new(
                failed_job_id.clone(),
                failed_token,
                Failure::BadPath,
            )))
            .await
            .expect("fail write")
            .data,
        Some(Ok(Reply::Transitioned))
    );
    let failed_awaiting = services[leader_index]
        .get_job(Request::new(GetJobRequest {
            job_id: "incident:hash-failed".into(),
        }))
        .await
        .expect("get awaiting failed job")
        .into_inner();
    assert_eq!(failed_awaiting.state, "AWAITING_ACK");
    assert_eq!(failed_awaiting.cut_k, 3);
    assert_eq!(
        leader
            .client_write(Log::AckCallback(AckCallback::new(failed_job_id)))
            .await
            .expect("failed ack write")
            .data,
        Some(Ok(Reply::Transitioned))
    );
    let failed = services[leader_index]
        .get_job(Request::new(GetJobRequest {
            job_id: "incident:hash-failed".into(),
        }))
        .await
        .expect("get failed job")
        .into_inner();
    assert_eq!(failed.state, "FAILED");
    assert_eq!(failed.cut_k, 3);

    for task in rpc_tasks {
        task.abort();
    }
    for node in &nodes {
        node.shutdown().await.expect("shutdown node");
    }
}

#[tokio::test]
async fn submit_job_rejects_fatal_or_shutdown_raft_without_redirect_mask() {
    let config = Arc::new(
        Config {
            heartbeat_interval: 50,
            election_timeout_min: 200,
            election_timeout_max: 400,
            ..Config::default()
        }
        .validate()
        .expect("raft config"),
    );
    let db = TempDb::new("coord-shutdown");
    let (log_store, store) = open_stores(&db.0).expect("open stores");
    let raft = Raft::build(
        1,
        config,
        TcpNetworkFactory::new(std::iter::empty::<(u64, String)>()),
        log_store,
        store.clone(),
    )
    .await
    .expect("build raft");
    raft.run();
    raft.initialize(BTreeSet::from([1]))
        .await
        .expect("initialize single node");
    wait_for_leader(std::slice::from_ref(&raft)).await;
    let service = CoordinatorService::new(raft.clone(), store, Arc::new(HashMap::new()));
    raft.shutdown().await.expect("shutdown");

    let status = service
        .submit_job(Request::new(SubmitJobRequest {
            job_id: "inc:shutdown".into(),
            incident_id: "inc".into(),
            photo_path: "/tmp/photo.png".into(),
            trace_id: String::new(),
        }))
        .await
        .expect_err("shutdown raft node must return Unavailable, not redirect");
    assert_eq!(status.code(), tonic::Code::Unavailable);
}
