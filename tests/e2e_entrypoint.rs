use consensus_rs::coordinator::v1::coordinator_client::CoordinatorClient;
use consensus_rs::coordinator::v1::{GetJobRequest, SubmitJobRequest};
use consensus_rs::inference::INFERENCE_SERVICE;
use consensus_rs::inference::v1;
use consensus_rs::inference::v1::inference_server::{Inference, InferenceServer};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinHandle;
use tonic::Request;
use tonic::transport::{Channel, Server};

const NODES: u64 = 5;
const TIMEOUT: Duration = Duration::from_secs(20);

fn unique_path(name: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "consensus-e2e-{}-{}-{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

fn free_addr() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local address")
}

struct FakeWorker {
    requests: Arc<Mutex<Vec<(u32, i32)>>>,
    delay: Duration,
}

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
        self.requests
            .lock()
            .expect("worker requests lock")
            .push((request.cut, request.part));
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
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

async fn spawn_worker(
    path: PathBuf,
    delay: Duration,
) -> (JoinHandle<()>, Arc<Mutex<Vec<(u32, i32)>>>) {
    let _ = std::fs::remove_file(&path);
    let listener = tokio::net::UnixListener::bind(&path).expect("bind worker socket");
    let (reporter, health_service) = tonic_health::server::health_reporter();
    reporter
        .set_service_status(INFERENCE_SERVICE, tonic_health::ServingStatus::Serving)
        .await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let worker = FakeWorker {
        requests: Arc::clone(&requests),
        delay,
    };
    let incoming = futures_util::stream::unfold(listener, |listener| async move {
        match listener.accept().await {
            Ok((stream, _)) => Some((Ok::<_, std::io::Error>(stream), listener)),
            Err(error) => Some((Err(error), listener)),
        }
    });
    let handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(InferenceServer::new(worker))
            .add_service(health_service)
            .serve_with_incoming(incoming)
            .await;
    });
    (handle, requests)
}

struct CallbackServer {
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
    handle: JoinHandle<()>,
}

async fn spawn_callback_server(status: u16) -> CallbackServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind callback server");
    let address = listener.local_addr().expect("callback address");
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
            let reason = match status {
                204 => "No Content",
                _ => "OK",
            };
            let response = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });
    CallbackServer {
        url: format!("http://{address}"),
        requests,
        handle,
    }
}

struct Cluster {
    children: Vec<Option<Child>>,
    data_dirs: Vec<PathBuf>,
}

impl Cluster {
    fn new(children: Vec<Child>, data_dirs: Vec<PathBuf>) -> Self {
        Self {
            children: children.into_iter().map(Some).collect(),
            data_dirs,
        }
    }

    fn kill(&mut self, index: usize) {
        if let Some(mut child) = self.children.get_mut(index).and_then(Option::take) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for child in self.children.iter_mut().flatten() {
            let _ = child.kill();
            let _ = child.wait();
        }
        for dir in &self.data_dirs {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

async fn connect_clients(addrs: &[SocketAddr]) -> Vec<CoordinatorClient<Channel>> {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let mut clients = Vec::new();
            let mut connected = true;
            for addr in addrs {
                match CoordinatorClient::connect(format!("http://{addr}")).await {
                    Ok(client) => clients.push(client),
                    Err(_) => {
                        connected = false;
                        break;
                    }
                }
            }
            if connected {
                return clients;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("connect coordinators")
}

#[allow(clippy::too_many_arguments)]
fn node_command(
    node_id: u64,
    data_dir: &Path,
    raft_addr: SocketAddr,
    coordinator_addr: SocketAddr,
    peers: &str,
    coordinator_peers: &str,
    workers: &str,
    cuts: &Path,
    callback_url: &str,
) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_consensus-rs"));
    let _ = std::fs::remove_dir_all(data_dir);
    command
        .env_clear()
        .env("CONSENSUS_NODE_ID", node_id.to_string())
        .env("CONSENSUS_DATA_DIR", data_dir)
        .env("CONSENSUS_RAFT_ADDR", raft_addr.to_string())
        .env("CONSENSUS_COORDINATOR_ADDR", coordinator_addr.to_string())
        .env("CONSENSUS_PEERS", peers)
        .env("CONSENSUS_COORDINATOR_PEERS", coordinator_peers)
        .env("CONSENSUS_WORKERS", workers)
        .env("CONSENSUS_CUTS", cuts)
        .env("CONSENSUS_CALLBACK_URL", callback_url)
        .env("CONSENSUS_WORKER_CONNECT_TIMEOUT_SECS", "5")
        .env("CONSENSUS_BOOTSTRAP", if node_id == 1 { "1" } else { "0" })
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}

fn spawn_cluster(
    raft_addrs: &[SocketAddr],
    coord_addrs: &[SocketAddr],
    socket_a: &Path,
    socket_b: &Path,
    cuts: &Path,
    callback_url: &str,
) -> Cluster {
    let peers = (0..NODES)
        .map(|index| {
            format!(
                "{}={}",
                index + 1,
                raft_addrs[usize::try_from(index).expect("index")]
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let coordinator_peers = (0..NODES)
        .map(|index| {
            format!(
                "{}={}",
                index + 1,
                coord_addrs[usize::try_from(index).expect("index")]
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let workers = format!("1={},2={}", socket_a.display(), socket_b.display());
    let mut data_dirs = Vec::new();
    let children = (0..NODES)
        .map(|index| {
            let offset = usize::try_from(index).expect("index");
            let node_id = index + 1;
            let data_dir = unique_path(&format!("node-{node_id}-data"));
            let child = node_command(
                node_id,
                &data_dir,
                raft_addrs[offset],
                coord_addrs[offset],
                &peers,
                &coordinator_peers,
                &workers,
                cuts,
                callback_url,
            )
            .spawn()
            .expect("spawn coordinator node");
            data_dirs.push(data_dir);
            child
        })
        .collect();
    Cluster::new(children, data_dirs)
}

fn write_cuts_table() -> PathBuf {
    let path = unique_path("cuts.csv");
    std::fs::write(
        &path,
        "k,t_first_ms,t_second_ms,t_total_ms,d_bytes\n0,0,0,2,602112\n1,0,0,1,4\n",
    )
    .expect("write cuts table");
    path
}

async fn submit_until_accepted(
    clients: &mut [CoordinatorClient<Channel>],
    request: &SubmitJobRequest,
) -> usize {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            for (index, client) in clients.iter_mut().enumerate() {
                if let Ok(response) = client.submit_job(Request::new(request.clone())).await
                    && response.into_inner().accepted
                {
                    return index;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("leader accepted job")
}

#[tokio::test]
async fn entrypoint_cluster_runs_job_to_done() {
    let socket_a = unique_path("worker-a.sock");
    let socket_b = unique_path("worker-b.sock");
    let (worker_a, worker_a_requests) = spawn_worker(socket_a.clone(), Duration::ZERO).await;
    let (worker_b, worker_b_requests) = spawn_worker(socket_b.clone(), Duration::ZERO).await;
    let callback = spawn_callback_server(200).await;

    let photo_path = unique_path("photo.png");
    image::RgbImage::from_pixel(4, 4, image::Rgb([128, 64, 32]))
        .save(&photo_path)
        .expect("write input photo");
    let cuts_path = write_cuts_table();
    let raft_addrs: Vec<SocketAddr> = (0..NODES).map(|_| free_addr()).collect();
    let coord_addrs: Vec<SocketAddr> = (0..NODES).map(|_| free_addr()).collect();
    let cluster = spawn_cluster(
        &raft_addrs,
        &coord_addrs,
        &socket_a,
        &socket_b,
        &cuts_path,
        &callback.url,
    );

    let mut clients = connect_clients(&coord_addrs).await;
    let job_id = "incident:hash";
    let submit_request = || SubmitJobRequest {
        job_id: job_id.into(),
        incident_id: "incident".into(),
        photo_path: photo_path.to_string_lossy().into_owned(),
        trace_id: String::new(),
    };
    let leader_index = submit_until_accepted(&mut clients, &submit_request()).await;

    let follower_index = (leader_index + 1) % usize::try_from(NODES).expect("nodes");
    let rejected = clients[follower_index]
        .submit_job(Request::new(submit_request()))
        .await
        .expect("follower submit")
        .into_inner();
    assert!(!rejected.accepted);
    assert_eq!(rejected.leader_hint, coord_addrs[leader_index].to_string());

    let done = tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Ok(response) = clients[leader_index]
                .get_job(Request::new(GetJobRequest {
                    job_id: job_id.into(),
                }))
                .await
            {
                let response = response.into_inner();
                if response.state == "DONE" {
                    return response;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("job reaches DONE");
    assert_ne!(done.request_id, 0);
    assert_eq!(done.cut_k, 1);
    assert!(done.label);
    assert_eq!(done.confidence, 90);
    let worker_a_calls = worker_a_requests.lock().expect("worker a lock").clone();
    let worker_b_calls = worker_b_requests.lock().expect("worker b lock").clone();
    assert_eq!(worker_a_calls.len(), 1);
    assert_eq!(worker_b_calls.len(), 1);
    assert_eq!(worker_a_calls[0].0, 1);
    assert_eq!(worker_b_calls[0].0, 1);
    let mut parts = vec![worker_a_calls[0].1, worker_b_calls[0].1];
    parts.sort_unstable();
    assert_eq!(parts, vec![v1::Part::First as i32, v1::Part::Second as i32]);

    {
        let requests = callback.requests.lock().expect("callback lock");
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert!(request.starts_with("PATCH /api/v1/incidents/incident/vision HTTP/1.1\r\n"));
        let body = request
            .split_once("\r\n\r\n")
            .map(|(_, body)| body)
            .expect("callback body");
        let body: serde_json::Value = serde_json::from_str(body).expect("callback json");
        assert_eq!(body["job_id"], job_id);
        assert_eq!(body["status"], "tagged");
        assert_eq!(body["label"], true);
        assert_eq!(body["confidence"], 90);
    }

    drop(cluster);
    worker_a.abort();
    worker_b.abort();
    callback.handle.abort();
    let _ = std::fs::remove_file(&photo_path);
    let _ = std::fs::remove_file(&socket_a);
    let _ = std::fs::remove_file(&socket_b);
    let _ = std::fs::remove_file(&cuts_path);
}

#[tokio::test]
async fn entrypoint_cluster_failover_after_leader_kill() {
    let socket_a = unique_path("failover-worker-a.sock");
    let socket_b = unique_path("failover-worker-b.sock");
    let (worker_a, worker_a_requests) =
        spawn_worker(socket_a.clone(), Duration::from_millis(300)).await;
    let (worker_b, worker_b_requests) =
        spawn_worker(socket_b.clone(), Duration::from_millis(300)).await;
    let callback = spawn_callback_server(200).await;

    let photo_path = unique_path("failover-photo.png");
    image::RgbImage::from_pixel(4, 4, image::Rgb([128, 64, 32]))
        .save(&photo_path)
        .expect("write input photo");
    let cuts_path = write_cuts_table();
    let raft_addrs: Vec<SocketAddr> = (0..NODES).map(|_| free_addr()).collect();
    let coord_addrs: Vec<SocketAddr> = (0..NODES).map(|_| free_addr()).collect();
    let mut cluster = spawn_cluster(
        &raft_addrs,
        &coord_addrs,
        &socket_a,
        &socket_b,
        &cuts_path,
        &callback.url,
    );

    let mut clients = connect_clients(&coord_addrs).await;
    let job_id = "incident:hash";
    let request = SubmitJobRequest {
        job_id: job_id.into(),
        incident_id: "incident".into(),
        photo_path: photo_path.to_string_lossy().into_owned(),
        trace_id: String::new(),
    };
    let leader_index = submit_until_accepted(&mut clients, &request).await;

    tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Ok(response) = clients[leader_index]
                .get_job(Request::new(GetJobRequest {
                    job_id: job_id.into(),
                }))
                .await
                && response.into_inner().state == "LEASED"
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("job leased before leader kill");
    cluster.kill(leader_index);

    let done = tokio::time::timeout(TIMEOUT, async {
        loop {
            for (index, client) in clients.iter_mut().enumerate() {
                if index == leader_index {
                    continue;
                }
                if let Ok(response) = client
                    .get_job(Request::new(GetJobRequest {
                        job_id: job_id.into(),
                    }))
                    .await
                {
                    let response = response.into_inner();
                    if response.state == "DONE" {
                        return response;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("job reaches DONE after leader kill");
    assert_ne!(done.request_id, 0);
    assert_eq!(done.cut_k, 1);
    assert!(done.label);
    assert_eq!(done.confidence, 90);

    let callback_requests = callback.requests.lock().expect("callback lock").clone();
    assert!(!callback_requests.is_empty());
    assert!(callback_requests.iter().all(|request| {
        request.starts_with("PATCH /api/v1/incidents/incident/vision HTTP/1.1\r\n")
    }));
    let mut worker_parts = Vec::new();
    worker_parts.extend(
        worker_a_requests
            .lock()
            .expect("worker a lock")
            .iter()
            .copied(),
    );
    worker_parts.extend(
        worker_b_requests
            .lock()
            .expect("worker b lock")
            .iter()
            .copied(),
    );
    assert!(worker_parts.contains(&(1, v1::Part::First as i32)));
    assert!(worker_parts.contains(&(1, v1::Part::Second as i32)));

    drop(cluster);
    worker_a.abort();
    worker_b.abort();
    callback.handle.abort();
    let _ = std::fs::remove_file(&photo_path);
    let _ = std::fs::remove_file(&socket_a);
    let _ = std::fs::remove_file(&socket_b);
    let _ = std::fs::remove_file(&cuts_path);
}

#[tokio::test]
async fn entrypoint_cluster_reports_bad_photo_failure() {
    let socket_a = unique_path("failure-worker-a.sock");
    let socket_b = unique_path("failure-worker-b.sock");
    let (worker_a, worker_a_requests) = spawn_worker(socket_a.clone(), Duration::ZERO).await;
    let (worker_b, worker_b_requests) = spawn_worker(socket_b.clone(), Duration::ZERO).await;
    let callback = spawn_callback_server(204).await;

    let photo_path = unique_path("missing-photo.png");
    let _ = std::fs::remove_file(&photo_path);
    let cuts_path = write_cuts_table();
    let raft_addrs: Vec<SocketAddr> = (0..NODES).map(|_| free_addr()).collect();
    let coord_addrs: Vec<SocketAddr> = (0..NODES).map(|_| free_addr()).collect();
    let cluster = spawn_cluster(
        &raft_addrs,
        &coord_addrs,
        &socket_a,
        &socket_b,
        &cuts_path,
        &callback.url,
    );

    let mut clients = connect_clients(&coord_addrs).await;
    let job_id = "incident:bad-path-hash";
    let request = SubmitJobRequest {
        job_id: job_id.into(),
        incident_id: "incident".into(),
        photo_path: photo_path.to_string_lossy().into_owned(),
        trace_id: String::new(),
    };
    let leader_index = submit_until_accepted(&mut clients, &request).await;

    let failed = tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Ok(response) = clients[leader_index]
                .get_job(Request::new(GetJobRequest {
                    job_id: job_id.into(),
                }))
                .await
            {
                let response = response.into_inner();
                if response.state == "FAILED" {
                    return response;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("job reaches FAILED");
    assert_ne!(failed.request_id, 0);
    assert_eq!(failed.cut_k, 1);
    assert_eq!(failed.failure_reason, "BadPath");
    assert!(!failed.label);
    assert_eq!(failed.confidence, 0);

    {
        let requests = callback.requests.lock().expect("callback lock");
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert!(request.starts_with("PATCH /api/v1/incidents/incident/vision HTTP/1.1\r\n"));
        let body = request
            .split_once("\r\n\r\n")
            .map(|(_, body)| body)
            .expect("callback body");
        let body: serde_json::Value = serde_json::from_str(body).expect("callback json");
        assert_eq!(body["job_id"], job_id);
        assert_eq!(body["status"], "failed");
        assert_eq!(body["failure_reason"], "BadPath");
    }
    assert!(
        worker_a_requests.lock().expect("worker a lock").is_empty(),
        "load_photo failure must not invoke infer"
    );
    assert!(
        worker_b_requests.lock().expect("worker b lock").is_empty(),
        "load_photo failure must not invoke infer"
    );

    drop(cluster);
    worker_a.abort();
    worker_b.abort();
    callback.handle.abort();
    let _ = std::fs::remove_file(&photo_path);
    let _ = std::fs::remove_file(&socket_a);
    let _ = std::fs::remove_file(&socket_b);
    let _ = std::fs::remove_file(&cuts_path);
}
