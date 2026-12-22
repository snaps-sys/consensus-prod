use super::{Raft, TypeConfig};

use crate::state::StateMachine;
use openraft::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, VoteOf};
use openraft::errors::{RPCError, StreamingError, Timeout as RaftTimeout, Unreachable};
use openraft::network::{RPCOption, RPCTypes, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse,
    TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default)]
pub struct NodeRegistry {
    nodes: Arc<Mutex<HashMap<u64, Raft>>>,
}

impl NodeRegistry {
    #[must_use]
    pub fn factory(&self) -> NetworkFactory {
        NetworkFactory {
            nodes: self.nodes.clone(),
        }
    }

    /// # Errors
    /// returns an io error when the registry lock is poisoned.
    pub fn insert(&self, node_id: u64, raft: Raft) -> std::io::Result<()> {
        let mut nodes = self
            .nodes
            .lock()
            .map_err(|_| std::io::Error::other("node registry lock poisoned"))?;
        nodes.insert(node_id, raft);
        Ok(())
    }
}

#[derive(Clone)]
pub struct NetworkFactory {
    nodes: Arc<Mutex<HashMap<u64, Raft>>>,
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = InProcessNetwork;

    async fn new_client(&mut self, target: u64, _node: &()) -> Self::Network {
        InProcessNetwork {
            nodes: self.nodes.clone(),
            target,
        }
    }
}

pub struct InProcessNetwork {
    nodes: Arc<Mutex<HashMap<u64, Raft>>>,
    target: u64,
}

impl InProcessNetwork {
    fn client(&self) -> Result<Raft, RPCError<TypeConfig>> {
        let nodes = self
            .nodes
            .lock()
            .map_err(|_| rpc_error(&"node registry lock poisoned"))?;
        nodes
            .get(&self.target)
            .cloned()
            .ok_or_else(|| rpc_error(&format!("node {} is not registered", self.target)))
    }
}

fn rpc_error(error: &impl ToString) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::from_string(error.to_string()))
}

impl RaftNetworkV2<TypeConfig> for InProcessNetwork {
    type SnapshotData = StateMachine;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let raft = self.client()?;
        raft.append_entries(rpc)
            .await
            .map_err(|error| rpc_error(&error))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let raft = self.client()?;
        raft.vote(rpc).await.map_err(|error| rpc_error(&error))
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let raft = self.client()?;
        raft.pre_vote(rpc).await.map_err(|error| rpc_error(&error))
    }

    // shortcut: in-process snapshot install runs to completion and ignores cancellation; the TCP transport honors it
    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: openraft::alias::SnapshotOf<TypeConfig, Self::SnapshotData>,
        _cancel: impl Future<Output = openraft::errors::ReplicationClosed>
        + openraft::OptionalSend
        + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let raft = self.client().map_err(|error| {
            StreamingError::Unreachable(Unreachable::from_string(error.to_string()))
        })?;
        raft.install_full_snapshot(vote, snapshot)
            .await
            .map_err(|error| {
                StreamingError::Unreachable(Unreachable::from_string(error.to_string()))
            })
    }

    async fn transfer_leader(
        &mut self,
        request: TransferLeaderRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        let raft = self.client()?;
        raft.handle_transfer_leader(request)
            .await
            .map_err(|error| rpc_error(&error))
    }
}

const MAX_RPC_FRAME_BYTES: usize = 128 << 20;
const FRAME_CHUNK_BYTES: usize = 16 * 1024;
// Whole-frame deadline: bounds stalled clients, but a max-size frame over a slow link needs
// >4.3 MiB/s; revisit if large snapshots over slow links become common.
const SERVER_IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_CONCURRENT_CONNECTIONS: usize = 64;

#[derive(Serialize, Deserialize)]
struct SnapshotWire {
    meta: SnapshotMetaOf<TypeConfig>,
    snapshot: StateMachine,
}

#[derive(Serialize, Deserialize)]
enum AppendWire {
    Ok(Option<LogIdOf<TypeConfig>>),
    Conflict {
        log_id: LogIdOf<TypeConfig>,
        hint: Option<Vec<LogIdOf<TypeConfig>>>,
    },
    HigherVote(VoteOf<TypeConfig>),
}

impl From<AppendResult<TypeConfig>> for AppendWire {
    fn from(result: AppendResult<TypeConfig>) -> Self {
        match result {
            Ok(log_id) => Self::Ok(log_id),
            Err(AppendError::Conflict { log_id, hint }) => Self::Conflict {
                log_id,
                hint: hint.map(|hint| hint.log_ids),
            },
            Err(AppendError::HigherVote(vote)) => Self::HigherVote(vote),
        }
    }
}

impl From<AppendWire> for AppendResult<TypeConfig> {
    fn from(wire: AppendWire) -> Self {
        match wire {
            AppendWire::Ok(log_id) => Ok(log_id),
            AppendWire::Conflict { log_id, hint } => Err(AppendError::Conflict {
                log_id,
                hint: hint.map(ConflictHint::new),
            }),
            AppendWire::HigherVote(vote) => Err(AppendError::HigherVote(vote)),
        }
    }
}

#[derive(Serialize, Deserialize)]
enum RpcRequest {
    AppendEntries(AppendEntriesRequest<TypeConfig>),
    Vote(VoteRequest<TypeConfig>),
    PreVote(VoteRequest<TypeConfig>),
    FullSnapshot(VoteOf<TypeConfig>, SnapshotWire),
    TransferLeader(TransferLeaderRequest<TypeConfig>),
}

#[derive(Serialize, Deserialize)]
enum RpcResponse {
    AppendEntries(Result<AppendWire, String>),
    Vote(Result<VoteResponse<TypeConfig>, String>),
    PreVote(Result<VoteResponse<TypeConfig>, String>),
    FullSnapshot(Result<SnapshotResponse<TypeConfig>, String>),
    TransferLeader(Result<TransferLeaderResponse<TypeConfig>, String>),
}

#[derive(Debug)]
enum FrameError {
    Io(String),
    TooLarge,
    Encode(String),
    Decode(String),
}

impl FrameError {
    fn is_io(&self) -> bool {
        matches!(self, Self::Io(_))
    }
}

impl fmt::Display for FrameError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(message) | Self::Encode(message) | Self::Decode(message) => {
                formatter.write_str(message)
            }
            Self::TooLarge => formatter.write_str("rpc frame too large"),
        }
    }
}

async fn read_frame<T: serde::de::DeserializeOwned>(
    stream: &mut TcpStream,
) -> Result<Option<T>, FrameError> {
    read_frame_limited(stream, MAX_RPC_FRAME_BYTES).await
}

async fn read_frame_limited<T: serde::de::DeserializeOwned>(
    stream: &mut TcpStream,
    max_frame_bytes: usize,
) -> Result<Option<T>, FrameError> {
    let mut length = [0u8; 4];
    let read = stream
        .read(&mut length[..1])
        .await
        .map_err(|error| FrameError::Io(format!("rpc read length failed: {error}")))?;
    if read == 0 {
        return Ok(None);
    }
    stream
        .read_exact(&mut length[1..])
        .await
        .map_err(|error| FrameError::Io(format!("rpc read length failed: {error}")))?;
    let length = usize::try_from(u32::from_be_bytes(length)).map_err(|_| FrameError::TooLarge)?;
    if length > max_frame_bytes {
        return Err(FrameError::TooLarge);
    }
    let mut payload = Vec::with_capacity(length.min(FRAME_CHUNK_BYTES));
    if length > 0 {
        let mut chunk = vec![0u8; length.min(FRAME_CHUNK_BYTES)];
        let mut remaining = length;
        while remaining > 0 {
            let want = remaining.min(chunk.len());
            stream
                .read_exact(&mut chunk[..want])
                .await
                .map_err(|error| FrameError::Io(format!("rpc read body failed: {error}")))?;
            payload.extend_from_slice(&chunk[..want]);
            remaining -= want;
        }
    }
    serde_json::from_slice(&payload)
        .map(Some)
        .map_err(|error| FrameError::Decode(format!("rpc decode failed: {error}")))
}

fn encode_frame<T: Serialize>(value: &T, max_frame_bytes: usize) -> Result<Vec<u8>, FrameError> {
    let mut frame = Vec::new();
    frame.extend_from_slice(&[0u8; 4]);
    serde_json::to_writer(&mut frame, value)
        .map_err(|error| FrameError::Encode(format!("rpc encode failed: {error}")))?;
    let payload_len = frame.len() - 4;
    if payload_len > max_frame_bytes {
        return Err(FrameError::TooLarge);
    }
    let length = u32::try_from(payload_len).map_err(|_| FrameError::TooLarge)?;
    frame[..4].copy_from_slice(&length.to_be_bytes());
    Ok(frame)
}

async fn write_frame<T: Serialize>(stream: &mut TcpStream, value: &T) -> Result<(), FrameError> {
    let frame = encode_frame(value, MAX_RPC_FRAME_BYTES)?;
    stream
        .write_all(&frame)
        .await
        .map_err(|error| FrameError::Io(format!("rpc write failed: {error}")))?;
    stream
        .flush()
        .await
        .map_err(|error| FrameError::Io(format!("rpc flush failed: {error}")))
}

/// length-prefixed json raft RPC listener for cross-process peers.
pub struct TcpRpcServer {
    listener: TcpListener,
    raft: Raft,
}

impl TcpRpcServer {
    /// # Errors
    /// returns an io error when the listen address cannot be bound.
    pub async fn bind(addr: SocketAddr, raft: Raft) -> std::io::Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        Ok(Self { listener, raft })
    }

    /// # Errors
    /// returns an io error when the bound address cannot be read.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub async fn run(self, cancel: CancellationToken) {
        let connections = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));
        loop {
            let permit = tokio::select! {
                () = cancel.cancelled() => return,
                permit = connections.clone().acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_) => return,
                },
            };
            tokio::select! {
                () = cancel.cancelled() => return,
                accepted = self.listener.accept() => {
                    if let Ok((stream, _)) = accepted {
                        let raft = self.raft.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            let _ = handle_connection(raft, stream).await;
                        });
                    } else {
                        drop(permit);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }
}

async fn handle_connection(raft: Raft, stream: TcpStream) -> Result<(), String> {
    handle_connection_with_timeout(raft, stream, SERVER_IO_TIMEOUT).await
}

async fn handle_connection_with_timeout(
    raft: Raft,
    mut stream: TcpStream,
    io_timeout: Duration,
) -> Result<(), String> {
    stream
        .set_nodelay(true)
        .map_err(|error| format!("rpc set_nodelay failed: {error}"))?;
    loop {
        let Some(request) = read_request(&mut stream, io_timeout).await? else {
            return Ok(());
        };
        let response = dispatch_request(&raft, request).await;
        tokio::time::timeout(io_timeout, write_frame(&mut stream, &response))
            .await
            .map_err(|_| format!("rpc write timed out after {io_timeout:?}"))?
            .map_err(|error| error.to_string())?;
    }
}

async fn read_request(
    stream: &mut TcpStream,
    io_timeout: Duration,
) -> Result<Option<RpcRequest>, String> {
    match tokio::time::timeout(io_timeout, read_frame(stream)).await {
        Ok(Ok(request)) => Ok(request),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err(format!("rpc read timed out after {io_timeout:?}")),
    }
}

async fn dispatch_request(raft: &Raft, request: RpcRequest) -> RpcResponse {
    match request {
        RpcRequest::AppendEntries(rpc) => RpcResponse::AppendEntries(
            raft.append_entries(rpc)
                .await
                .map(AppendWire::from)
                .map_err(|error| error.to_string()),
        ),
        RpcRequest::Vote(rpc) => {
            RpcResponse::Vote(raft.vote(rpc).await.map_err(|error| error.to_string()))
        }
        RpcRequest::PreVote(rpc) => {
            RpcResponse::PreVote(raft.pre_vote(rpc).await.map_err(|error| error.to_string()))
        }
        RpcRequest::FullSnapshot(vote, snapshot) => {
            let snapshot = SnapshotOf::<TypeConfig, StateMachine> {
                meta: snapshot.meta,
                snapshot: snapshot.snapshot,
            };
            RpcResponse::FullSnapshot(
                raft.install_full_snapshot(vote, snapshot)
                    .await
                    .map_err(|error| error.to_string()),
            )
        }
        RpcRequest::TransferLeader(rpc) => RpcResponse::TransferLeader(
            raft.handle_transfer_leader(rpc)
                .await
                .map_err(|error| error.to_string()),
        ),
    }
}

#[derive(Copy, Clone)]
enum Lane {
    Control,
    Replication,
}

struct Peer {
    addr: String,
    control: AsyncMutex<Option<TcpStream>>,
    replication: AsyncMutex<Option<TcpStream>>,
}

impl Peer {
    fn lane(&self, lane: Lane) -> &AsyncMutex<Option<TcpStream>> {
        match lane {
            Lane::Control => &self.control,
            Lane::Replication => &self.replication,
        }
    }
}

#[derive(Clone)]
pub struct TcpNetworkFactory {
    peers: Arc<HashMap<u64, Arc<Peer>>>,
}

impl TcpNetworkFactory {
    #[must_use]
    pub fn new(peers: impl IntoIterator<Item = (u64, impl Into<String>)>) -> Self {
        let peers = peers
            .into_iter()
            .map(|(id, addr)| {
                (
                    id,
                    Arc::new(Peer {
                        addr: addr.into(),
                        control: AsyncMutex::new(None),
                        replication: AsyncMutex::new(None),
                    }),
                )
            })
            .collect();
        Self {
            peers: Arc::new(peers),
        }
    }
}

impl RaftNetworkFactory<TypeConfig> for TcpNetworkFactory {
    type Network = TcpNetwork;

    async fn new_client(&mut self, target: u64, _node: &()) -> Self::Network {
        TcpNetwork {
            target,
            peer: self.peers.get(&target).cloned(),
        }
    }
}

pub struct TcpNetwork {
    target: u64,
    peer: Option<Arc<Peer>>,
}

enum CallError {
    Timeout,
    Transport(String),
}

async fn connect_peer(addr: &str) -> Result<TcpStream, String> {
    let stream = TcpStream::connect(addr)
        .await
        .map_err(|error| format!("connect {addr} failed: {error}"))?;
    stream
        .set_nodelay(true)
        .map_err(|error| format!("set nodelay for {addr} failed: {error}"))?;
    Ok(stream)
}

async fn exchange(stream: &mut TcpStream, request: &RpcRequest) -> Result<RpcResponse, FrameError> {
    write_frame(stream, request).await?;
    read_frame::<RpcResponse>(stream)
        .await?
        .ok_or_else(|| FrameError::Io("connection closed before response".to_string()))
}

impl TcpNetwork {
    async fn call(
        &self,
        lane: Lane,
        request: &RpcRequest,
        timeout: Duration,
    ) -> Result<RpcResponse, CallError> {
        let peer = self
            .peer
            .as_ref()
            .ok_or_else(|| CallError::Transport("peer address is not configured".to_string()))?;
        tokio::time::timeout(timeout, async move {
            let mut connection = peer.lane(lane).lock().await;
            let mut retried = false;
            loop {
                let mut stream = match connection.take() {
                    Some(stream) => stream,
                    None => connect_peer(&peer.addr)
                        .await
                        .map_err(CallError::Transport)?,
                };
                match exchange(&mut stream, request).await {
                    Ok(response) => {
                        *connection = Some(stream);
                        return Ok(response);
                    }
                    Err(error) if error.is_io() && !retried => {
                        retried = true;
                    }
                    Err(error) => return Err(CallError::Transport(error.to_string())),
                }
            }
        })
        .await
        .map_err(|_| CallError::Timeout)?
    }

    async fn call_dedicated(
        &self,
        request: &RpcRequest,
        timeout: Duration,
    ) -> Result<RpcResponse, CallError> {
        let peer = self
            .peer
            .as_ref()
            .ok_or_else(|| CallError::Transport("peer address is not configured".to_string()))?;
        tokio::time::timeout(timeout, async move {
            let mut retried = false;
            loop {
                let mut stream = connect_peer(&peer.addr)
                    .await
                    .map_err(CallError::Transport)?;
                match exchange(&mut stream, request).await {
                    Ok(response) => return Ok(response),
                    Err(error) if error.is_io() && !retried => {
                        retried = true;
                    }
                    Err(error) => return Err(CallError::Transport(error.to_string())),
                }
            }
        })
        .await
        .map_err(|_| CallError::Timeout)?
    }

    // TcpNetworkFactory is not given this node's id; openraft uses it only for timeout diagnostics.
    fn rpc_error(
        &self,
        action: RPCTypes,
        timeout: Duration,
        error: CallError,
    ) -> RPCError<TypeConfig> {
        match error {
            CallError::Timeout => RPCError::Timeout(RaftTimeout {
                action,
                id: 0,
                target: self.target,
                timeout,
            }),
            CallError::Transport(message) => rpc_error(&message),
        }
    }

    fn streaming_error(&self, timeout: Duration, error: CallError) -> StreamingError<TypeConfig> {
        match error {
            CallError::Timeout => StreamingError::Timeout(RaftTimeout {
                action: RPCTypes::InstallSnapshot,
                id: 0,
                target: self.target,
                timeout,
            }),
            CallError::Transport(message) => {
                StreamingError::Unreachable(Unreachable::from_string(message))
            }
        }
    }
}

impl RaftNetworkV2<TypeConfig> for TcpNetwork {
    type SnapshotData = StateMachine;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let timeout = option.soft_ttl();
        let request = RpcRequest::AppendEntries(rpc);
        match self.call(Lane::Replication, &request, timeout).await {
            Ok(RpcResponse::AppendEntries(result)) => result
                .map(AppendResult::from)
                .map_err(|error| rpc_error(&error)),
            Ok(_) => Err(rpc_error(&"unexpected append_entries response")),
            Err(error) => Err(self.rpc_error(RPCTypes::AppendEntries, timeout, error)),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let timeout = option.soft_ttl();
        let request = RpcRequest::Vote(rpc);
        match self.call(Lane::Control, &request, timeout).await {
            Ok(RpcResponse::Vote(result)) => result.map_err(|error| rpc_error(&error)),
            Ok(_) => Err(rpc_error(&"unexpected vote response")),
            Err(error) => Err(self.rpc_error(RPCTypes::Vote, timeout, error)),
        }
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let timeout = option.soft_ttl();
        let request = RpcRequest::PreVote(rpc);
        match self.call(Lane::Control, &request, timeout).await {
            Ok(RpcResponse::PreVote(result)) => result.map_err(|error| rpc_error(&error)),
            Ok(_) => Err(rpc_error(&"unexpected pre_vote response")),
            Err(error) => Err(self.rpc_error(RPCTypes::PreVote, timeout, error)),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, Self::SnapshotData>,
        cancel: impl Future<Output = openraft::errors::ReplicationClosed>
        + openraft::OptionalSend
        + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let timeout = option.soft_ttl();
        let request = RpcRequest::FullSnapshot(
            vote,
            SnapshotWire {
                meta: snapshot.meta,
                snapshot: snapshot.snapshot,
            },
        );
        let call = self.call_dedicated(&request, timeout);
        tokio::pin!(call);
        tokio::pin!(cancel);
        let response = tokio::select! {
            closed = &mut cancel => return Err(StreamingError::Closed(closed)),
            result = &mut call => result,
        };
        match response {
            Ok(RpcResponse::FullSnapshot(result)) => {
                result.map_err(|error| StreamingError::Unreachable(Unreachable::from_string(error)))
            }
            Ok(_) => Err(StreamingError::Unreachable(Unreachable::from_string(
                "unexpected full_snapshot response",
            ))),
            Err(error) => Err(self.streaming_error(timeout, error)),
        }
    }

    async fn transfer_leader(
        &mut self,
        request: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        let timeout = option.soft_ttl();
        let request = RpcRequest::TransferLeader(request);
        match self.call(Lane::Control, &request, timeout).await {
            Ok(RpcResponse::TransferLeader(result)) => result.map_err(|error| rpc_error(&error)),
            Ok(_) => Err(rpc_error(&"unexpected transfer_leader response")),
            Err(error) => Err(self.rpc_error(RPCTypes::TransferLeader, timeout, error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    async fn stream_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let connect = TcpStream::connect(addr);
        let accept = listener.accept();
        let (client, accepted) = tokio::join!(connect, accept);
        (client.expect("connect"), accepted.expect("accept").0)
    }

    #[test]
    fn encode_frame_rejects_oversized_payload() {
        let value = "x".repeat(32);
        assert!(matches!(
            encode_frame(&value, 16),
            Err(FrameError::TooLarge)
        ));
    }

    #[test]
    fn encode_frame_prefixes_length_into_single_buffer() {
        let frame = encode_frame(&"abc", 16).expect("encode frame");
        assert_eq!(&frame[..4], &5u32.to_be_bytes());
        assert_eq!(&frame[4..], br#""abc""#);
    }

    #[tokio::test]
    async fn read_frame_rejects_oversized_declared_length() {
        let (mut writer, mut reader) = stream_pair().await;
        writer
            .write_all(&17u32.to_be_bytes())
            .await
            .expect("write header");
        writer.flush().await.expect("flush");
        let error = read_frame_limited::<serde_json::Value>(&mut reader, 16)
            .await
            .expect_err("oversized frame must fail");
        assert!(matches!(error, FrameError::TooLarge));
    }

    #[tokio::test]
    async fn read_frame_reads_payload_incrementally() {
        let (mut writer, mut reader) = stream_pair().await;
        let payload = br#""incremental""#;
        let mut wire = u32::try_from(payload.len())
            .expect("length")
            .to_be_bytes()
            .to_vec();
        wire.extend_from_slice(payload);
        let write_task = tokio::spawn(async move {
            for byte in wire {
                writer.write_all(&[byte]).await.expect("write byte");
            }
            writer.flush().await.expect("flush");
        });
        let value: String = read_frame_limited(&mut reader, 1024)
            .await
            .expect("read frame")
            .expect("frame present");
        assert_eq!(value, "incremental");
        write_task.await.expect("writer task");
    }

    #[tokio::test]
    async fn read_request_times_out_for_stalled_connection() {
        let (client, mut server) = stream_pair().await;
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            read_request(&mut server, Duration::from_millis(50)),
        )
        .await
        .expect("read_request should time out promptly");
        match result {
            Err(message) => assert!(message.contains("timed out"), "{message}"),
            Ok(_) => panic!("stalled connection should time out"),
        }
        drop(client);
    }
}
