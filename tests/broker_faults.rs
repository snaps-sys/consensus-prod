mod common;

use common::TempDb;
use consensus_rs::broker::{Broker, BrokerConfig, CutTable, HttpVisionCallback, WorkerPool};
use consensus_rs::consensus::{NodeRegistry, Raft, StateMachineStore, open_stores};
use consensus_rs::id::{IncidentId, JobId};
use consensus_rs::inference::v1;
use consensus_rs::inference::v1::inference_server::{Inference, InferenceServer};
use consensus_rs::inference::{INFERENCE_SERVICE, WorkerClient};
use consensus_rs::state::{JobPhase, Log};
use consensus_rs::types::command::SubmitJob;
use consensus_rs::types::outcome::{Failure, InferenceResult, Outcome, Reply};
use openraft::Config;
use std::collections::BTreeSet;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinHandle;

const NODE_IDS: [u64; 3] = [1, 2, 3];
const TIMEOUT: Duration = Duration::from_secs(10);
const CUTS: &str = "k,t_first_ms,t_second_ms,t_total_ms,d_bytes
0,0,0,2,602112
1,0,0,1,4
";

fn unique_path(name: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "consensus-broker-faults-{}-{}-{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

#[derive(Clone)]
struct RecordingWorker {
    calls: Arc<Mutex<Vec<(u32, v1::Part)>>>,
    fail_second_remaining: Arc<AtomicUsize>,
}

impl RecordingWorker {
    fn new(fail_second: usize) -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
            fail_second_remaining: Arc::new(AtomicUsize::new(fail_second)),
        }
    }

    fn calls(&self) -> Vec<(u32, v1::Part)> {
        self.calls.lock().expect("calls lock").clone()
    }

    fn consume_failure(&self) -> bool {
        let mut remaining = self.fail_second_remaining.load(Ordering::SeqCst);
        while remaining > 0 {
            match self.fail_second_remaining.compare_exchange_weak(
                remaining,
                remaining - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(actual) => remaining = actual,
            }
        }
        false
    }
}

#[tonic::async_trait]
impl Inference for RecordingWorker {
    async fn infer(
        &self,
        request: tonic::Request<v1::InferRequest>,
    ) -> Result<tonic::Response<v1::InferResponse>, tonic::Status> {
        let request = request.into_inner();
        if request.request_id == 0 {
            return Err(tonic::Status::invalid_argument("zero request id"));
        }
        let part = if request.part == v1::Part::First as i32 {
            v1::Part::First
        } else if request.part == v1::Part::Second as i32 {
            v1::Part::Second
        } else {
            return Err(tonic::Status::invalid_argument("invalid part"));
        };
        self.calls
            .lock()
            .expect("calls lock")
            .push((request.cut, part));
        if part == v1::Part::Second && self.consume_failure() {
            return Err(tonic::Status::unavailable("injected second-part failure"));
        }
        let response = if request.cut == 0 || part == v1::Part::Second {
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

async fn spawn_worker(path: PathBuf, worker: RecordingWorker) -> JoinHandle<()> {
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
            .add_service(InferenceServer::new(worker))
            .add_service(health_service)
            .serve_with_incoming(incoming)
            .await;
    })
}

struct CallbackServer {
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
    timestamps: Arc<Mutex<Vec<Instant>>>,
    success: Arc<AtomicBool>,
    handle: JoinHandle<()>,
}

impl CallbackServer {
    async fn spawn(success: bool) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind callback server");
        let address = listener.local_addr().expect("callback server address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let timestamps = Arc::new(Mutex::new(Vec::new()));
        let success = Arc::new(AtomicBool::new(success));
        let recorded = Arc::clone(&requests);
        let recorded_timestamps = Arc::clone(&timestamps);
        let gate = Arc::clone(&success);
        let handle = tokio::spawn(async move {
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
                recorded_timestamps
                    .lock()
                    .expect("timestamp lock")
                    .push(Instant::now());
                recorded
                    .lock()
                    .expect("callback lock")
                    .push(String::from_utf8_lossy(&buffer).to_string());
                let status = if gate.load(Ordering::SeqCst) {
                    "200 OK"
                } else {
                    "400 Bad Request"
                };
                let response =
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });
        Self {
            url: format!("http://{address}"),
            requests,
            timestamps,
            success,
            handle,
        }
    }

    fn allow_success(&self) {
        self.success.store(true, Ordering::SeqCst);
    }

    fn request_count(&self) -> usize {
        self.requests.lock().expect("callback lock").len()
    }

    fn timestamps(&self) -> Vec<Instant> {
        self.timestamps.lock().expect("timestamp lock").clone()
    }
}

struct Cluster {
    nodes: Vec<Raft>,
    stores: Vec<StateMachineStore>,
    leader_index: usize,
}

impl Cluster {
    fn leader(&self) -> Raft {
        self.nodes[self.leader_index].clone()
    }

    fn leader_store(&self) -> StateMachineStore {
        self.stores[self.leader_index].clone()
    }

    async fn shutdown(self) {
        for node in &self.nodes {
            node.shutdown().await.expect("shutdown node");
        }
    }
}

async fn spawn_cluster() -> Cluster {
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
        let db = TempDb::new(&format!("broker-faults-{node_id}"));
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
    Cluster {
        nodes,
        stores,
        leader_index,
    }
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

async fn wait_for_phase(stores: &[StateMachineStore], job_id: &JobId, expected: &JobPhase) {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let replicated = stores.iter().all(|store| {
                store
                    .job(job_id)
                    .expect("job state")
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

async fn wait_for_leader_phase(store: &StateMachineStore, job_id: &JobId, expected: &JobPhase) {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let matched = store
                .job(job_id)
                .expect("job state")
                .is_some_and(|shell| shell.phase() == expected);
            if matched {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("leader job state");
}

async fn wait_for_callback_requests(server: &CallbackServer, count: usize) {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            if server.request_count() >= count {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("callback requests");
}

async fn remove_file(path: &Path) {
    let _ = tokio::fs::remove_file(path).await;
}

fn write_photo() -> PathBuf {
    let path = unique_path("photo.png");
    image::RgbImage::from_pixel(4, 4, image::Rgb([128, 64, 32]))
        .save(&path)
        .expect("write input photo");
    path
}

async fn connect_workers(socket_a: &Path, socket_b: &Path) -> [WorkerClient; 2] {
    let worker_a = WorkerClient::connect(
        NonZeroU16::new(1).expect("worker id"),
        socket_a.to_path_buf(),
    )
    .await
    .expect("connect worker a");
    let worker_b = WorkerClient::connect(
        NonZeroU16::new(2).expect("worker id"),
        socket_b.to_path_buf(),
    )
    .await
    .expect("connect worker b");
    [worker_a, worker_b]
}

fn broker_config(
    callback_retry_delay: Duration,
    callback_max_retry_delay: Duration,
) -> BrokerConfig {
    BrokerConfig {
        worker_timeout: Duration::from_secs(2),
        health_timeout: Duration::from_secs(2),
        max_attempts: 3,
        retry_delay: Duration::from_millis(20),
        callback_retry_delay,
        callback_max_retry_delay,
        ..BrokerConfig::default()
    }
}

async fn start_broker(
    cluster: &Cluster,
    workers: [WorkerClient; 2],
    callback_url: &str,
    config: BrokerConfig,
) -> JoinHandle<()> {
    let pool = WorkerPool::new(workers).expect("worker pool");
    let cuts = CutTable::parse_csv(CUTS).expect("cut table");
    let callback =
        Arc::new(HttpVisionCallback::new(callback_url, Duration::from_secs(2)).expect("callback"));
    let broker = Broker::new(
        cluster.leader(),
        cluster.leader_store(),
        pool,
        cuts,
        callback,
        config,
    )
    .expect("broker");
    broker.spawn(tokio_util::sync::CancellationToken::new())
}

async fn submit_named_job(leader: &Raft, tensor_path: &Path, incident: &str, hash: &str) -> JobId {
    let incident_id = IncidentId::new(incident.into()).expect("incident id");
    let job_id = JobId::new(format!("{incident}:{hash}")).expect("job id");
    let submit = SubmitJob::new(
        job_id.clone(),
        incident_id,
        hash.into(),
        tensor_path.to_path_buf(),
    )
    .expect("submit command");
    let response = leader
        .client_write(Log::SubmitJob(submit))
        .await
        .expect("submit job");
    assert_eq!(response.data, Some(Ok(Reply::Created)));
    job_id
}

async fn submit_job(leader: &Raft, tensor_path: &Path) -> JobId {
    submit_named_job(leader, tensor_path, "incident", "hash").await
}

#[tokio::test]
async fn second_part_retry_excludes_first_worker() {
    let cluster = spawn_cluster().await;
    let tensor_path = write_photo();
    let socket_a = unique_path("worker-a.sock");
    let socket_b = unique_path("worker-b.sock");
    let worker_a = RecordingWorker::new(0);
    let worker_b = RecordingWorker::new(1);
    let calls_a = worker_a.clone();
    let calls_b = worker_b.clone();
    let server_a = spawn_worker(socket_a.clone(), worker_a).await;
    let server_b = spawn_worker(socket_b.clone(), worker_b).await;
    let workers = connect_workers(&socket_a, &socket_b).await;
    let callback = CallbackServer::spawn(true).await;
    let broker_handle = start_broker(
        &cluster,
        workers,
        &callback.url,
        broker_config(Duration::from_millis(10), Duration::from_millis(40)),
    )
    .await;
    let job_id = submit_job(&cluster.leader(), &tensor_path).await;

    let expected = JobPhase::Done(InferenceResult::new(true, 90).expect("result"));
    wait_for_phase(&cluster.stores, &job_id, &expected).await;

    let calls_a = calls_a.calls();
    assert_eq!(calls_a.len(), 1, "worker a calls: {calls_a:?}");
    assert!(
        calls_a
            .iter()
            .all(|(cut, part)| *cut == 1 && *part == v1::Part::First)
    );
    let calls_b = calls_b.calls();
    assert_eq!(calls_b.len(), 2, "worker b calls: {calls_b:?}");
    assert!(
        calls_b
            .iter()
            .all(|(cut, part)| *cut == 1 && *part == v1::Part::Second)
    );

    broker_handle.abort();
    callback.handle.abort();
    server_a.abort();
    server_b.abort();
    cluster.shutdown().await;
    remove_file(&tensor_path).await;
    remove_file(&socket_a).await;
    remove_file(&socket_b).await;
}

#[tokio::test]
async fn second_part_exhaustion_fails_without_first_worker() {
    let cluster = spawn_cluster().await;
    let tensor_path = write_photo();
    let socket_a = unique_path("worker-a.sock");
    let socket_b = unique_path("worker-b.sock");
    let worker_a = RecordingWorker::new(0);
    let worker_b = RecordingWorker::new(usize::MAX);
    let calls_a = worker_a.clone();
    let calls_b = worker_b.clone();
    let server_a = spawn_worker(socket_a.clone(), worker_a).await;
    let server_b = spawn_worker(socket_b.clone(), worker_b).await;
    let workers = connect_workers(&socket_a, &socket_b).await;
    let callback = CallbackServer::spawn(true).await;
    let broker_handle = start_broker(
        &cluster,
        workers,
        &callback.url,
        broker_config(Duration::from_millis(10), Duration::from_millis(40)),
    )
    .await;
    let job_id = submit_job(&cluster.leader(), &tensor_path).await;

    let expected = JobPhase::Failed(Failure::RetryExhausted);
    wait_for_phase(&cluster.stores, &job_id, &expected).await;

    let calls_a = calls_a.calls();
    assert_eq!(calls_a.len(), 1, "worker a calls: {calls_a:?}");
    assert!(
        calls_a
            .iter()
            .all(|(cut, part)| *cut == 1 && *part == v1::Part::First)
    );
    let calls_b = calls_b.calls();
    assert_eq!(calls_b.len(), 3, "worker b calls: {calls_b:?}");
    assert!(
        calls_b
            .iter()
            .all(|(cut, part)| *cut == 1 && *part == v1::Part::Second)
    );

    broker_handle.abort();
    callback.handle.abort();
    server_a.abort();
    server_b.abort();
    cluster.shutdown().await;
    remove_file(&tensor_path).await;
    remove_file(&socket_a).await;
    remove_file(&socket_b).await;
}

#[tokio::test]
async fn permanent_callback_retries_with_backoff_until_success() {
    let cluster = spawn_cluster().await;
    let tensor_path = write_photo();
    let socket_a = unique_path("worker-a.sock");
    let socket_b = unique_path("worker-b.sock");
    let worker_a = RecordingWorker::new(0);
    let worker_b = RecordingWorker::new(0);
    let server_a = spawn_worker(socket_a.clone(), worker_a).await;
    let server_b = spawn_worker(socket_b.clone(), worker_b).await;
    let workers = connect_workers(&socket_a, &socket_b).await;
    let callback = CallbackServer::spawn(false).await;
    let broker_handle = start_broker(
        &cluster,
        workers,
        &callback.url,
        broker_config(Duration::from_millis(10), Duration::from_millis(40)),
    )
    .await;
    let job_id = submit_job(&cluster.leader(), &tensor_path).await;

    wait_for_callback_requests(&callback, 2).await;
    let awaiting = JobPhase::AwaitingAck(Outcome::Success(
        InferenceResult::new(true, 90).expect("result"),
    ));
    wait_for_leader_phase(&cluster.leader_store(), &job_id, &awaiting).await;

    let timestamps = callback.timestamps();
    assert!(timestamps.len() >= 2, "timestamps: {timestamps:?}");
    let gap = timestamps[1].duration_since(timestamps[0]);
    assert!(
        gap >= Duration::from_millis(8),
        "callback retried after only {gap:?}"
    );
    {
        let requests = callback.requests.lock().expect("callback lock");
        assert!(requests.len() >= 2);
        for request in requests.iter() {
            assert!(request.starts_with("PATCH /api/v1/incidents/incident/vision HTTP/1.1\r\n"));
        }
    }

    callback.allow_success();
    let done = JobPhase::Done(InferenceResult::new(true, 90).expect("result"));
    wait_for_phase(&cluster.stores, &job_id, &done).await;

    broker_handle.abort();
    callback.handle.abort();
    server_a.abort();
    server_b.abort();
    cluster.shutdown().await;
    remove_file(&tensor_path).await;
    remove_file(&socket_a).await;
    remove_file(&socket_b).await;
}

#[tokio::test]
async fn stuck_callbacks_do_not_consume_inference_slots() {
    let cluster = spawn_cluster().await;
    let tensor_path = write_photo();
    let socket_a = unique_path("worker-a.sock");
    let socket_b = unique_path("worker-b.sock");
    let worker_a = RecordingWorker::new(0);
    let worker_b = RecordingWorker::new(0);
    let server_a = spawn_worker(socket_a.clone(), worker_a).await;
    let server_b = spawn_worker(socket_b.clone(), worker_b).await;
    let workers = connect_workers(&socket_a, &socket_b).await;
    let callback = CallbackServer::spawn(false).await;
    let mut config = broker_config(Duration::from_millis(10), Duration::from_millis(40));
    config.max_concurrent_jobs = 1;
    let broker_handle = start_broker(&cluster, workers, &callback.url, config).await;

    let job1 = submit_named_job(&cluster.leader(), &tensor_path, "incident-1", "hash-1").await;
    let awaiting = JobPhase::AwaitingAck(Outcome::Success(
        InferenceResult::new(true, 90).expect("result"),
    ));
    wait_for_leader_phase(&cluster.leader_store(), &job1, &awaiting).await;
    wait_for_callback_requests(&callback, 1).await;

    let job2 = submit_named_job(&cluster.leader(), &tensor_path, "incident-2", "hash-2").await;
    wait_for_phase(&cluster.stores, &job2, &awaiting).await;
    let job1_phase = cluster
        .leader_store()
        .job(&job1)
        .expect("job state")
        .expect("job1 present")
        .phase()
        .clone();
    assert_eq!(job1_phase, awaiting);

    broker_handle.abort();
    callback.handle.abort();
    server_a.abort();
    server_b.abort();
    cluster.shutdown().await;
    remove_file(&tensor_path).await;
    remove_file(&socket_a).await;
    remove_file(&socket_b).await;
}
