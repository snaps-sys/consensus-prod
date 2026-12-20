use consensus_rs::broker::{Broker, BrokerConfig, CutTable, HttpVisionCallback, WorkerPool};
use consensus_rs::consensus::{Raft, TcpNetworkFactory, TcpRpcServer, open_stores};
use consensus_rs::coordinator::{CoordinatorServer, CoordinatorService};
use consensus_rs::inference::WorkerClient;
use std::collections::{BTreeSet, HashMap};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;

type BoxError = Box<dyn std::error::Error>;
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

struct Config {
    node_id: u64,
    data_dir: PathBuf,
    raft_addr: SocketAddr,
    coordinator_addr: SocketAddr,
    peers: HashMap<u64, String>,
    coordinator_peers: HashMap<u64, String>,
    workers: Vec<(NonZeroU16, PathBuf)>,
    cuts_path: PathBuf,
    callback_url: String,
    callback_token: Option<String>,
    bootstrap: bool,
    worker_connect_timeout: Duration,
    broker: BrokerConfig,
}

fn config_error(message: impl Into<String>) -> BoxError {
    Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        message.into(),
    ))
}

fn required_env(key: &str) -> Result<String, BoxError> {
    std::env::var(key).map_err(|_| config_error(format!("missing env {key}")))
}

fn parse_peers(value: &str) -> Result<HashMap<u64, String>, BoxError> {
    let mut peers = HashMap::new();
    for entry in value
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
    {
        let (id, address) = entry
            .split_once('=')
            .ok_or_else(|| config_error(format!("invalid peer entry {entry}")))?;
        let id: u64 = id
            .parse()
            .map_err(|_| config_error(format!("invalid peer id {id}")))?;
        if peers.contains_key(&id) {
            return Err(config_error(format!("duplicate peer id {id}")));
        }
        validate_host_port_for("peer", address)?;
        peers.insert(id, address.to_string());
    }
    Ok(peers)
}

fn valid_hostname(host: &str) -> bool {
    if host.is_empty() || host.len() > 253 {
        return false;
    }
    if host.parse::<Ipv4Addr>().is_ok() {
        return true;
    }
    host.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            && label.as_bytes()[0].is_ascii_alphanumeric()
            && label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
    })
}

fn invalid_host_port_for(kind: &str, address: &str) -> BoxError {
    config_error(format!("invalid {kind} address {address}"))
}

fn validate_host_port_for(kind: &str, address: &str) -> Result<(), BoxError> {
    let port = if let Some(rest) = address.strip_prefix('[') {
        let (host, rest) = rest
            .split_once(']')
            .ok_or_else(|| invalid_host_port_for(kind, address))?;
        if host.is_empty() {
            return Err(config_error(format!("empty {kind} address")));
        }
        if host.parse::<Ipv6Addr>().is_err() {
            return Err(invalid_host_port_for(kind, address));
        }
        rest.strip_prefix(':')
            .ok_or_else(|| invalid_host_port_for(kind, address))?
    } else {
        let (host, port) = address
            .split_once(':')
            .ok_or_else(|| invalid_host_port_for(kind, address))?;
        if host.is_empty() {
            return Err(config_error(format!("empty {kind} address")));
        }
        if !valid_hostname(host) {
            return Err(invalid_host_port_for(kind, address));
        }
        port
    };
    if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid_host_port_for(kind, address));
    }
    let port: u16 = port
        .parse()
        .map_err(|_| invalid_host_port_for(kind, address))?;
    if port == 0 {
        return Err(config_error(format!(
            "{kind} port must be nonzero: {address}"
        )));
    }
    Ok(())
}

fn parse_coordinator_peers(value: Option<String>) -> Result<HashMap<u64, String>, BoxError> {
    let mut peers = HashMap::new();
    let Some(value) = value else {
        return Ok(peers);
    };
    for entry in value
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
    {
        let (id, address) = entry
            .split_once('=')
            .ok_or_else(|| config_error(format!("invalid coordinator peer entry {entry}")))?;
        let id: u64 = id
            .parse()
            .map_err(|_| config_error(format!("invalid coordinator peer id {id}")))?;
        if address.is_empty() {
            return Err(config_error("empty coordinator peer address"));
        }
        validate_host_port_for("coordinator peer", address)?;
        if peers.contains_key(&id) {
            return Err(config_error(format!("duplicate coordinator peer id {id}")));
        }
        peers.insert(id, address.to_string());
    }
    Ok(peers)
}

fn parse_workers(value: &str) -> Result<Vec<(NonZeroU16, PathBuf)>, BoxError> {
    let mut workers = Vec::new();
    for entry in value
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
    {
        let (id, path) = entry
            .split_once('=')
            .ok_or_else(|| config_error(format!("invalid worker entry {entry}")))?;
        let id: u16 = id
            .parse()
            .map_err(|_| config_error(format!("invalid worker id {id}")))?;
        let id = NonZeroU16::new(id).ok_or_else(|| config_error("worker id must be nonzero"))?;
        let path = PathBuf::from(path);
        if path.as_os_str().is_empty() {
            return Err(config_error("worker socket path is empty"));
        }
        if workers.iter().any(|(existing, _)| *existing == id) {
            return Err(config_error(format!("duplicate worker id {id}")));
        }
        if workers.iter().any(|(_, existing)| existing == &path) {
            return Err(config_error(format!(
                "duplicate worker socket path {}",
                path.display()
            )));
        }
        workers.push((id, path));
    }
    if workers.is_empty() {
        return Err(config_error("worker list must include at least one worker"));
    }
    Ok(workers)
}

fn parse_optional_u64(key: &str, default: u64) -> Result<u64, BoxError> {
    match std::env::var(key) {
        Ok(value) => value
            .parse()
            .map_err(|_| config_error(format!("invalid {key}"))),
        Err(_) => Ok(default),
    }
}

fn parse_optional_f64(key: &str, default: f64) -> Result<f64, BoxError> {
    match std::env::var(key) {
        Ok(value) => value
            .parse()
            .map_err(|_| config_error(format!("invalid {key}"))),
        Err(_) => Ok(default),
    }
}

impl Config {
    fn from_env() -> Result<Self, BoxError> {
        let node_id = required_env("CONSENSUS_NODE_ID")?
            .parse()
            .map_err(|_| config_error("invalid CONSENSUS_NODE_ID"))?;
        let data_dir = PathBuf::from(required_env("CONSENSUS_DATA_DIR")?);
        if data_dir.as_os_str().is_empty() {
            return Err(config_error("CONSENSUS_DATA_DIR must be non-empty"));
        }
        let raft_addr = required_env("CONSENSUS_RAFT_ADDR")?
            .parse()
            .map_err(|_| config_error("invalid CONSENSUS_RAFT_ADDR"))?;
        let coordinator_addr = required_env("CONSENSUS_COORDINATOR_ADDR")?
            .parse()
            .map_err(|_| config_error("invalid CONSENSUS_COORDINATOR_ADDR"))?;
        let peers = parse_peers(&required_env("CONSENSUS_PEERS")?)?;
        if !peers.contains_key(&node_id) {
            return Err(config_error("CONSENSUS_PEERS must include this node id"));
        }
        let workers = parse_workers(&required_env("CONSENSUS_WORKERS")?)?;
        let cuts_path = PathBuf::from(required_env("CONSENSUS_CUTS")?);
        let callback_url = required_env("CONSENSUS_CALLBACK_URL")?;
        let callback_token = std::env::var("CONSENSUS_CALLBACK_TOKEN")
            .ok()
            .filter(|value| !value.is_empty());
        let bootstrap = std::env::var("CONSENSUS_BOOTSTRAP")
            .is_ok_and(|value| matches!(value.as_str(), "1" | "true"));
        let worker_connect_timeout = Duration::from_secs(parse_optional_u64(
            "CONSENSUS_WORKER_CONNECT_TIMEOUT_SECS",
            15,
        )?);
        let mut broker = BrokerConfig::default();
        broker.bandwidth_bytes_per_ms = parse_optional_f64(
            "CONSENSUS_BANDWIDTH_BYTES_PER_MS",
            broker.bandwidth_bytes_per_ms,
        )?;
        broker.broker_ms = parse_optional_f64("CONSENSUS_BROKER_MS", broker.broker_ms)?;
        broker.initial_p_fail =
            parse_optional_f64("CONSENSUS_INITIAL_P_FAIL", broker.initial_p_fail)?;
        Ok(Self {
            node_id,
            data_dir,
            raft_addr,
            coordinator_addr,
            peers,
            coordinator_peers: parse_coordinator_peers(
                std::env::var("CONSENSUS_COORDINATOR_PEERS").ok(),
            )?,
            workers,
            cuts_path,
            callback_url,
            callback_token,
            bootstrap,
            worker_connect_timeout,
            broker,
        })
    }
}

fn worker_connect_timeout(worker_id: NonZeroU16, socket_path: &Path) -> BoxError {
    Box::new(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!(
            "timed out connecting to worker {worker_id} at {}",
            socket_path.display()
        ),
    ))
}

async fn connect_worker(
    worker_id: NonZeroU16,
    socket_path: &Path,
    timeout: Duration,
) -> Result<WorkerClient, BoxError> {
    const RETRY_DELAY: Duration = Duration::from_millis(150);
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(worker_connect_timeout(worker_id, socket_path));
        }
        match tokio::time::timeout(remaining, WorkerClient::connect(worker_id, socket_path)).await {
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(error)) => {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(Box::new(error));
                }
                tokio::time::sleep(remaining.min(RETRY_DELAY)).await;
            }
            Err(_) => return Err(worker_connect_timeout(worker_id, socket_path)),
        }
    }
}

const COORDINATOR_SERVICE: &str = "coordinator.v1.Coordinator";

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

async fn join_with_timeout(name: &str, mut handle: JoinHandle<()>) {
    if tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut handle)
        .await
        .is_err()
    {
        eprintln!("{name} did not exit within {SHUTDOWN_TIMEOUT:?}; aborting");
        handle.abort();
        let _ = handle.await;
    }
}

async fn run(config: Config) -> Result<(), BoxError> {
    let raft_config = Arc::new(
        openraft::Config {
            heartbeat_interval: 100,
            election_timeout_min: 300,
            election_timeout_max: 600,
            enable_pre_vote: Some(true),
            ..openraft::Config::default()
        }
        .validate()?,
    );
    let (log_store, store) = open_stores(&config.data_dir.join("raft.redb"))?;
    let network = TcpNetworkFactory::new(config.peers.clone());
    let raft = Raft::build(
        config.node_id,
        raft_config,
        network,
        log_store,
        store.clone(),
    )
    .await?;
    let cancel = CancellationToken::new();
    let rpc_server = TcpRpcServer::bind(config.raft_addr, raft.clone()).await?;
    raft.run();
    let rpc_task = tokio::spawn(rpc_server.run(cancel.clone()));

    let mut clients = Vec::new();
    for (worker_id, socket_path) in &config.workers {
        clients.push(connect_worker(*worker_id, socket_path, config.worker_connect_timeout).await?);
    }
    let pool = WorkerPool::new(clients)?;
    let cuts_csv = std::fs::read_to_string(&config.cuts_path)?;
    let cuts = CutTable::parse_csv(&cuts_csv)?;
    let callback = Arc::new(
        HttpVisionCallback::new(&config.callback_url, Duration::from_secs(5))?
            .with_token(config.callback_token)?,
    );
    let broker = Broker::new(
        raft.clone(),
        store.clone(),
        pool,
        cuts,
        callback,
        config.broker,
    )?;
    let broker_task = broker.spawn(cancel.clone());

    if config.bootstrap && !raft.is_initialized().await? {
        let members: BTreeSet<u64> = config.peers.keys().copied().collect();
        raft.initialize(members).await?;
    }

    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    health_reporter
        .set_service_status(COORDINATOR_SERVICE, tonic_health::ServingStatus::Serving)
        .await;
    let shutdown_reporter = health_reporter.clone();

    let service = CoordinatorService::new(
        raft.clone(),
        store.clone(),
        Arc::new(config.coordinator_peers),
    );
    let coordinator = CoordinatorServer::new(service);
    let serve_result = Server::builder()
        .add_service(health_service)
        .add_service(coordinator)
        .serve_with_shutdown(config.coordinator_addr, async move {
            shutdown_signal().await;
            shutdown_reporter
                .set_service_status("", tonic_health::ServingStatus::NotServing)
                .await;
            shutdown_reporter
                .set_service_status(COORDINATOR_SERVICE, tonic_health::ServingStatus::NotServing)
                .await;
        })
        .await;

    cancel.cancel();
    join_with_timeout("broker", broker_task).await;
    if let Err(error) = raft.shutdown().await {
        eprintln!("raft shutdown failed: {error}");
    }
    join_with_timeout("raft rpc server", rpc_task).await;
    serve_result?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let config = Config::from_env()?;
    let trace_guard = consensus_rs::trace::init_from_env().await?;
    let run_result = run(config).await;
    if let Some(guard) = trace_guard {
        guard.shutdown().await?;
    }
    run_result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_peers() {
        let peers = parse_peers("1=127.0.0.1:5001, 2=127.0.0.1:5002").expect("peers");
        assert_eq!(peers.len(), 2);
        assert_eq!(peers.get(&1).map(String::as_str), Some("127.0.0.1:5001"));
        assert_eq!(peers.get(&2).map(String::as_str), Some("127.0.0.1:5002"));
    }

    #[test]
    fn parses_dns_peer_hostname() {
        let peers = parse_peers("1=cons-1:6001,2=localhost:5001").expect("dns peer");
        assert_eq!(peers.get(&1).map(String::as_str), Some("cons-1:6001"));
        assert_eq!(peers.get(&2).map(String::as_str), Some("localhost:5001"));
    }

    #[test]
    fn rejects_invalid_peer_addresses() {
        for value in ["1=", "1=:5001", "1=host:", "1=host:0"] {
            assert!(parse_peers(value).is_err(), "expected {value:?} to fail");
        }
        let too_long = format!("1={}:5001", "a".repeat(254));
        assert!(parse_peers(&too_long).is_err());
    }

    #[test]
    fn rejects_duplicate_peer_ids() {
        let error = parse_peers("1=127.0.0.1:5001,1=127.0.0.1:5002").unwrap_err();
        assert_eq!(error.to_string(), "duplicate peer id 1");
    }

    #[test]
    fn parses_workers() {
        let workers = parse_workers("1=/tmp/one.sock, 2=/tmp/two.sock").expect("workers");
        assert_eq!(
            workers,
            vec![
                (
                    NonZeroU16::new(1).expect("nonzero"),
                    PathBuf::from("/tmp/one.sock"),
                ),
                (
                    NonZeroU16::new(2).expect("nonzero"),
                    PathBuf::from("/tmp/two.sock"),
                ),
            ]
        );
    }

    #[test]
    fn rejects_empty_worker_list() {
        for value in ["", " , , "] {
            let error = parse_workers(value).unwrap_err();
            assert_eq!(
                error.to_string(),
                "worker list must include at least one worker"
            );
        }
    }

    #[test]
    fn rejects_duplicate_workers() {
        let error = parse_workers("1=/tmp/a.sock,1=/tmp/b.sock").unwrap_err();
        assert_eq!(error.to_string(), "duplicate worker id 1");
        let error = parse_workers("1=/tmp/a.sock,2=/tmp/a.sock").unwrap_err();
        assert_eq!(
            error.to_string(),
            "duplicate worker socket path /tmp/a.sock"
        );
    }

    #[test]
    fn parses_coordinator_peers() {
        assert!(parse_coordinator_peers(None).expect("peers").is_empty());
        let peers = parse_coordinator_peers(Some(
            "1=coordinator-a:9000,2=127.0.0.1:9001,3=[::1]:9002".to_string(),
        ))
        .expect("peers");
        assert_eq!(peers.len(), 3);
        assert_eq!(
            peers.get(&1).map(String::as_str),
            Some("coordinator-a:9000")
        );
        assert_eq!(peers.get(&2).map(String::as_str), Some("127.0.0.1:9001"));
        assert_eq!(peers.get(&3).map(String::as_str), Some("[::1]:9002"));
    }

    #[test]
    fn rejects_duplicate_coordinator_peer_ids() {
        let error =
            parse_coordinator_peers(Some("1=host-a:9000,1=host-b:9001".to_string())).unwrap_err();
        assert_eq!(error.to_string(), "duplicate coordinator peer id 1");
    }

    #[tokio::test]
    async fn connect_worker_times_out_promptly() {
        let socket_path =
            std::env::temp_dir().join(format!("consensus-rs-missing-{}.sock", std::process::id()));
        let worker_id = NonZeroU16::new(1).expect("nonzero");
        for timeout in [Duration::ZERO, Duration::from_millis(20)] {
            let start = tokio::time::Instant::now();
            let error = connect_worker(worker_id, &socket_path, timeout)
                .await
                .err()
                .expect("missing socket must time out");
            assert_eq!(
                error
                    .downcast_ref::<std::io::Error>()
                    .map(std::io::Error::kind),
                Some(std::io::ErrorKind::TimedOut)
            );
            assert!(start.elapsed() < Duration::from_secs(1));
        }
    }

    #[test]
    fn rejects_malformed_coordinator_peer_addresses() {
        for address in [
            "",
            ":9000",
            "host:",
            "host",
            "host:abc",
            "host:0",
            "host:70000",
            "host:9000extra",
            "host:9000/extra",
            "host:9000:1",
            "host name:9000",
            "[]:9000",
            "[::1]",
            "[::1]:",
            "[::1]:0",
            "[::1]9000",
            "[not-ipv6]:9000",
            "[::1]:9000extra",
        ] {
            let value = Some(format!("1={address}"));
            let result = parse_coordinator_peers(value);
            assert!(result.is_err(), "expected {address:?} to be rejected");
        }
    }
}
