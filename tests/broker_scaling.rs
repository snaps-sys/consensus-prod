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
use consensus_rs::types::outcome::{InferenceResult, Reply};
use openraft::Config;
use std::collections::BTreeSet;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinHandle;

const NODE_IDS: [u64; 3] = [1, 2, 3];
const JOB_COUNT: usize = 3;
const TIMEOUT: Duration = Duration::from_secs(15);
const CUTS: &str = "k,t_first_ms,t_second_ms,t_total_ms,d_bytes
0,0,0,2,602112
1,0,0,1,4
";

fn unique_path(name: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "consensus-broker-scaling-{}-{}-{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

#[derive(Clone)]
struct ScalingWorker {
    active: Arc<AtomicUsize>,
    max_active: Arc<AtomicUsize>,
    delay: Duration,
}

#[tonic::async_trait]
impl Inference for ScalingWorker {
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
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(active, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        self.active.fetch_sub(1, Ordering::SeqCst);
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

async fn spawn_worker(path: PathBuf, worker: ScalingWorker) -> JoinHandle<()> {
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
    handle: JoinHandle<()>,
}

impl CallbackServer {
    async fn spawn() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind callback server");
        let address = listener.local_addr().expect("callback server address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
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
                recorded
                    .lock()
                    .expect("callback lock")
                    .push(String::from_utf8_lossy(&buffer).to_string());
                let response = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });
        Self {
            url: format!("http://{address}"),
            requests,
            handle,
        }
    }

    fn request_count(&self) -> usize {
        self.requests.lock().expect("callback lock").len()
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
        let db = TempDb::new(&format!("broker-scaling-{node_id}"));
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

async fn wait_for_done(stores: &[StateMachineStore], job_id: &JobId, expected: &JobPhase) {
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
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("state replicated to all nodes");
}

async fn submit_job(leader: &Raft, tensor_path: &Path, index: usize) -> JobId {
    let incident = format!("incident-{index}");
    let hash = format!("hash-{index}");
    let incident_id = IncidentId::new(incident.clone()).expect("incident id");
    let job_id = JobId::new(format!("{incident}:{hash}")).expect("job id");
    let submit = SubmitJob::new(job_id.clone(), incident_id, hash, tensor_path.to_path_buf())
        .expect("submit command");
    let response = leader
        .client_write(Log::SubmitJob(submit))
        .await
        .expect("submit job");
    assert_eq!(response.data, Some(Ok(Reply::Created)));
    job_id
}

async fn remove_file(path: &Path) {
    let _ = tokio::fs::remove_file(path).await;
}

#[tokio::test]
async fn broker_caps_concurrent_jobs() {
    let cluster = spawn_cluster().await;
    let tensor_path = unique_path("photo.png");
    image::RgbImage::from_pixel(4, 4, image::Rgb([128, 64, 32]))
        .save(&tensor_path)
        .expect("write input photo");
    let socket_a = unique_path("worker-a.sock");
    let socket_b = unique_path("worker-b.sock");
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let delay = Duration::from_millis(50);
    let worker_a = ScalingWorker {
        active: Arc::clone(&active),
        max_active: Arc::clone(&max_active),
        delay,
    };
    let worker_b = ScalingWorker {
        active: Arc::clone(&active),
        max_active: Arc::clone(&max_active),
        delay,
    };
    let server_a = spawn_worker(socket_a.clone(), worker_a).await;
    let server_b = spawn_worker(socket_b.clone(), worker_b).await;
    let worker_a = WorkerClient::connect(NonZeroU16::new(1).expect("worker id"), socket_a.clone())
        .await
        .expect("connect worker a");
    let worker_b = WorkerClient::connect(NonZeroU16::new(2).expect("worker id"), socket_b.clone())
        .await
        .expect("connect worker b");
    let pool = WorkerPool::new([worker_a, worker_b]).expect("worker pool");
    let cuts = CutTable::parse_csv(CUTS).expect("cut table");
    let callback_server = CallbackServer::spawn().await;
    let callback = Arc::new(
        HttpVisionCallback::new(&callback_server.url, Duration::from_secs(2)).expect("callback"),
    );

    let mut job_ids = Vec::new();
    for index in 0..JOB_COUNT {
        job_ids.push(submit_job(&cluster.leader(), &tensor_path, index).await);
    }

    let broker = Broker::new(
        cluster.leader(),
        cluster.leader_store(),
        pool,
        cuts,
        callback,
        BrokerConfig {
            worker_timeout: Duration::from_secs(2),
            health_timeout: Duration::from_secs(2),
            max_attempts: 2,
            retry_delay: Duration::from_millis(20),
            callback_retry_delay: Duration::from_millis(20),
            callback_max_retry_delay: Duration::from_millis(100),
            max_concurrent_jobs: 1,
            ..BrokerConfig::default()
        },
    )
    .expect("broker");
    let broker_handle = broker.spawn(tokio_util::sync::CancellationToken::new());

    let expected = JobPhase::Done(InferenceResult::new(true, 90).expect("result"));
    for job_id in &job_ids {
        wait_for_done(&cluster.stores, job_id, &expected).await;
    }

    let observed = max_active.load(Ordering::SeqCst);
    assert_eq!(observed, 1, "max concurrent inference calls");
    assert_eq!(active.load(Ordering::SeqCst), 0, "active inference calls");
    assert_eq!(callback_server.request_count(), JOB_COUNT);

    broker_handle.abort();
    callback_server.handle.abort();
    server_a.abort();
    server_b.abort();
    cluster.shutdown().await;
    remove_file(&tensor_path).await;
    remove_file(&socket_a).await;
    remove_file(&socket_b).await;
}
