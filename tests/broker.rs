mod common;

use common::TempDb;
use consensus_rs::broker::{Broker, BrokerConfig, CutTable, HttpVisionCallback, WorkerPool};
use consensus_rs::consensus::{NodeRegistry, Raft, StateMachineStore, open_stores};
use consensus_rs::id::{IncidentId, JobId};
use consensus_rs::inference::v1;
use consensus_rs::inference::v1::inference_server::{Inference, InferenceServer};
use consensus_rs::inference::{INFERENCE_SERVICE, WorkerClient};
use consensus_rs::state::JobPhase;
use consensus_rs::state::Log;
use consensus_rs::types::command::SubmitJob;
use consensus_rs::types::outcome::{InferenceResult, Reply};
use openraft::Config;
use std::collections::BTreeSet;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinHandle;

const NODE_IDS: [u64; 3] = [1, 2, 3];
const TIMEOUT: Duration = Duration::from_secs(10);

fn unique_path(name: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "consensus-broker-{}-{}-{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

struct FakeWorker;

#[tonic::async_trait]
impl Inference for FakeWorker {
    async fn infer(
        &self,
        request: tonic::Request<v1::InferRequest>,
    ) -> Result<tonic::Response<v1::InferResponse>, tonic::Status> {
        let request = request.into_inner();
        if request.request_id == 0 {
            return Err(tonic::Status::invalid_argument("zero request id"));
        }
        let response = if request.cut == 0 || request.part == v1::Part::Second as i32 {
            v1::InferResponse {
                request_id: request.request_id,
                shape: vec![],
                dtype: v1::DType::DtypeFloat32 as i32,
                payload: vec![],
                label: true,
                confidence: 90,
                compute_us: 0,
            }
        } else {
            v1::InferResponse {
                request_id: request.request_id,
                shape: vec![1, 1],
                dtype: v1::DType::DtypeFloat32 as i32,
                payload: vec![0; 4],
                label: false,
                confidence: 0,
                compute_us: 0,
            }
        };
        Ok(tonic::Response::new(response))
    }
}

async fn spawn_worker(path: PathBuf) -> JoinHandle<()> {
    let _ = std::fs::remove_file(&path);
    let listener = tokio::net::UnixListener::bind(&path).expect("bind worker socket");
    let (reporter, health_service) = tonic_health::server::health_reporter();
    reporter
        .set_service_status(INFERENCE_SERVICE, tonic_health::ServingStatus::Serving)
        .await;
    let incoming = futures_util::stream::unfold(listener, |listener| async move {
        match listener.accept().await {
            Ok((stream, _)) => Some((Ok::<_, std::io::Error>(stream), listener)),
            Err(error) => Some((Err(error), listener)),
        }
    });
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(InferenceServer::new(FakeWorker))
            .add_service(health_service)
            .serve_with_incoming(incoming)
            .await;
    })
}

async fn spawn_callback_server() -> (String, Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind callback server");
    let address = listener.local_addr().expect("callback server address");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&requests);
    let handle = tokio::spawn(async move {
        let mut count = 0;
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buffer = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                let read = stream.read(&mut chunk).await.unwrap_or(0);
                if read == 0 {
                    break;
                }
                buffer.extend_from_slice(&chunk[..read]);
                if let Some(headers_end) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&buffer[..headers_end]);
                    let content_length = headers
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    if buffer.len() >= headers_end + 4 + content_length {
                        break;
                    }
                }
            }
            recorded
                .lock()
                .expect("callback lock")
                .push(String::from_utf8_lossy(&buffer).to_string());
            count += 1;
            let status = if count == 1 {
                "500 Internal Server Error"
            } else {
                "200 OK"
            };
            let response =
                format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });
    (format!("http://{address}"), requests, handle)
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

async fn wait_for_done(stores: &[StateMachineStore], job_id: &JobId, expected: &JobPhase) {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let replicated = stores.iter().all(|store| {
                store
                    .state()
                    .expect("job state")
                    .get(job_id)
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

async fn remove_file(path: &Path) {
    let _ = tokio::fs::remove_file(path).await;
}

#[tokio::test]
async fn broker_runs_submitted_job_to_done() {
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
        let db = TempDb::new(&format!("broker-{node_id}"));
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
    let leader = nodes[leader_index].clone();

    let tensor_path = unique_path("photo.png");
    image::RgbImage::from_pixel(4, 4, image::Rgb([128, 64, 32]))
        .save(&tensor_path)
        .expect("write input photo");
    let socket_a = unique_path("worker-a.sock");
    let socket_b = unique_path("worker-b.sock");
    let server_a = spawn_worker(socket_a.clone()).await;
    let server_b = spawn_worker(socket_b.clone()).await;

    let worker_a = WorkerClient::connect(NonZeroU16::new(1).expect("worker id"), socket_a.clone())
        .await
        .expect("connect worker a");
    let worker_b = WorkerClient::connect(NonZeroU16::new(2).expect("worker id"), socket_b.clone())
        .await
        .expect("connect worker b");
    let pool = WorkerPool::new([worker_a, worker_b]).expect("worker pool");
    let cuts = CutTable::parse_csv(
        "k,t_first_ms,t_second_ms,t_total_ms,d_bytes\n0,0,0,2,602112\n1,0,0,1,4\n",
    )
    .expect("cut table");
    let (callback_url, callback_requests, callback_server) = spawn_callback_server().await;
    let callback =
        Arc::new(HttpVisionCallback::new(&callback_url, Duration::from_secs(2)).expect("callback"));
    let broker = Broker::new(
        leader.clone(),
        stores[leader_index].clone(),
        pool,
        cuts,
        callback.clone(),
        BrokerConfig {
            worker_timeout: Duration::from_secs(2),
            health_timeout: Duration::from_secs(2),
            max_attempts: 2,
            retry_delay: Duration::from_millis(50),
            callback_retry_delay: Duration::from_millis(50),
            ..BrokerConfig::default()
        },
    )
    .expect("broker");
    let broker_handle = broker.spawn(tokio_util::sync::CancellationToken::new());

    let incident_id = IncidentId::new("incident".into()).expect("incident id");
    let job_id = JobId::new("incident:hash".into()).expect("job id");
    let submit = SubmitJob::new(
        job_id.clone(),
        incident_id.clone(),
        "hash".into(),
        tensor_path.clone(),
    )
    .expect("submit command");
    let response = leader
        .client_write(Log::SubmitJob(submit))
        .await
        .expect("submit job");
    assert_eq!(response.data, Some(Ok(Reply::Created)));

    let expected_result = InferenceResult::new(true, 90).expect("result");
    let expected_phase = JobPhase::Done(expected_result);
    wait_for_done(&stores, &job_id, &expected_phase).await;
    {
        let requests = callback_requests.lock().expect("callback lock");
        assert_eq!(requests.len(), 2);
        for request in requests.iter() {
            assert!(request.starts_with("PATCH /api/v1/incidents/incident/vision HTTP/1.1\r\n"));
            let body = request
                .split_once("\r\n\r\n")
                .map(|(_, body)| body)
                .expect("callback body");
            let body: serde_json::Value = serde_json::from_str(body).expect("callback json");
            assert_eq!(body["job_id"], "incident:hash");
            assert_eq!(body["status"], "tagged");
            assert_eq!(body["label"], true);
            assert_eq!(body["confidence"], 90);
        }
    }

    broker_handle.abort();
    callback_server.abort();
    server_a.abort();
    server_b.abort();
    for node in &nodes {
        node.shutdown().await.expect("shutdown node");
    }
    remove_file(&tensor_path).await;
    remove_file(&socket_a).await;
    remove_file(&socket_b).await;
}
