mod common;

use common::TempDb;
use consensus_rs::consensus::{Raft, TcpNetworkFactory, TcpRpcServer, TypeConfig, open_stores};
use consensus_rs::state::StateMachine;
use openraft::alias::{SnapshotMetaOf, SnapshotOf, VoteOf};
use openraft::errors::{RPCError, ReplicationClosed, StreamingError};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{VoteRequest, VoteResponse};
use openraft::{Config, Vote};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

#[derive(Debug, Serialize, Deserialize)]
enum ClientRequest {
    Vote(VoteRequest<TypeConfig>),
}

#[derive(Debug, Serialize, Deserialize)]
enum TestResponse {
    Vote(Result<VoteResponse<TypeConfig>, String>),
}

fn vote_request(term: u64, candidate: u64) -> VoteRequest<TypeConfig> {
    VoteRequest::new(Vote::new(term, candidate), None)
}

async fn write_raw_frame(stream: &mut TcpStream, payload: &[u8]) -> std::io::Result<()> {
    let length = u32::try_from(payload.len()).expect("test frame length fits u32");
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(payload);
    stream.write_all(&frame).await?;
    stream.flush().await
}

async fn read_raw_frame(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut length = [0u8; 4];
    stream.read_exact(&mut length).await?;
    let length = usize::try_from(u32::from_be_bytes(length)).expect("frame length fits usize");
    let mut payload = vec![0u8; length];
    stream.read_exact(&mut payload).await?;
    Ok(payload)
}

fn vote_response_payload(vote: VoteOf<TypeConfig>) -> Vec<u8> {
    serde_json::to_vec(&TestResponse::Vote(Ok(VoteResponse::new(vote, None, true))))
        .expect("encode response")
}

async fn spawn_raft_server() -> (Raft, SocketAddr, JoinHandle<()>) {
    let config = Arc::new(
        Config {
            heartbeat_interval: 1000,
            election_timeout_min: 2000,
            election_timeout_max: 3000,
            enable_heartbeat: false,
            enable_elect: false,
            ..Config::default()
        }
        .validate()
        .expect("raft config"),
    );
    let _db = TempDb::new("tcp-rpc");
    let (log_store, sm_store) = open_stores(&_db.0).expect("open stores");
    let raft = Raft::build(
        1,
        config,
        TcpNetworkFactory::new(Vec::<(u64, String)>::new()),
        log_store,
        sm_store,
    )
    .await
    .expect("build raft node");
    let server = TcpRpcServer::bind(
        "127.0.0.1:0".parse().expect("loopback address"),
        raft.clone(),
    )
    .await
    .expect("bind rpc server");
    let addr = server.local_addr().expect("local address");
    let task = tokio::spawn(server.run(tokio_util::sync::CancellationToken::new()));
    raft.run();
    (raft, addr, task)
}

async fn spawn_stall_server() -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind stall server");
    let addr = listener.local_addr().expect("local address");
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let _stream = stream;
                std::future::pending::<()>().await;
            });
        }
    });
    (addr, task)
}

#[tokio::test]
async fn framing_roundtrip_serves_two_sequential_requests_on_one_connection() {
    let (raft, addr, server_task) = spawn_raft_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    for term in [1u64, 2u64] {
        let payload = serde_json::to_vec(&ClientRequest::Vote(vote_request(term, 2)))
            .expect("encode request");
        write_raw_frame(&mut stream, &payload)
            .await
            .expect("write first frame");
        let response_payload = read_raw_frame(&mut stream).await.expect("read response");
        match serde_json::from_slice::<TestResponse>(&response_payload).expect("decode response") {
            TestResponse::Vote(result) => {
                let response = result.expect("vote response ok");
                assert_eq!(response.vote, Vote::new(term, 2));
            }
        }
    }
    server_task.abort();
    raft.shutdown().await.expect("shutdown raft node");
}

#[tokio::test]
async fn server_rejects_oversized_frame_length() {
    let (raft, addr, server_task) = spawn_raft_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let oversized = (128u32 << 20) + 1;
    stream
        .write_all(&oversized.to_be_bytes())
        .await
        .expect("write oversized length");
    stream.flush().await.expect("flush");
    let mut byte = [0u8; 1];
    let read = tokio::time::timeout(Duration::from_secs(1), stream.read(&mut byte))
        .await
        .expect("server should close oversized connection")
        .expect("read eof");
    assert_eq!(read, 0);
    server_task.abort();
    raft.shutdown().await.expect("shutdown raft node");
}

#[tokio::test]
async fn client_reuses_one_connection_across_concurrent_clients() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test server");
    let addr = listener.local_addr().expect("local address");
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_count = Arc::clone(&accepted);
    let server_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            accepted_count.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                while let Ok(payload) = read_raw_frame(&mut stream).await {
                    if serde_json::from_slice::<ClientRequest>(&payload).is_err() {
                        break;
                    }
                    let response = vote_response_payload(Vote::new(1, 1));
                    if write_raw_frame(&mut stream, &response).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    let mut factory = TcpNetworkFactory::new([(2, addr.to_string())]);
    let mut first_client = factory.new_client(2, &()).await;
    let mut second_client = factory.new_client(2, &()).await;
    let option = RPCOption::new(Duration::from_secs(2));
    let (first, second) = tokio::join!(
        first_client.vote(vote_request(1, 10), option.clone()),
        second_client.vote(vote_request(1, 20), option),
    );
    assert!(first.expect("first vote").vote_granted);
    assert!(second.expect("second vote").vote_granted);
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        1,
        "shared client should reuse a single peer connection"
    );
    server_task.abort();
}

#[tokio::test]
async fn client_reconnects_once_after_server_closes_connection() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test server");
    let addr = listener.local_addr().expect("local address");
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_count = Arc::clone(&accepted);
    let server_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            accepted_count.fetch_add(1, Ordering::SeqCst);
            let Ok(payload) = read_raw_frame(&mut stream).await else {
                continue;
            };
            if serde_json::from_slice::<ClientRequest>(&payload).is_err() {
                continue;
            }
            let response = vote_response_payload(Vote::new(1, 1));
            if write_raw_frame(&mut stream, &response).await.is_ok() {
                let _ = stream.shutdown().await;
            }
        }
    });
    let mut factory = TcpNetworkFactory::new([(2, addr.to_string())]);
    let mut client = factory.new_client(2, &()).await;
    let option = RPCOption::new(Duration::from_secs(2));
    let first = client
        .vote(vote_request(1, 10), option.clone())
        .await
        .expect("first vote");
    assert!(first.vote_granted);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let second = client
        .vote(vote_request(1, 10), option)
        .await
        .expect("second vote reconnects");
    assert!(second.vote_granted);
    assert!(
        accepted.load(Ordering::SeqCst) >= 2,
        "client should dial a new connection after the server closes the old one"
    );
    server_task.abort();
}

#[tokio::test]
async fn server_bounds_concurrent_connections() {
    // Mirrors MAX_CONCURRENT_CONNECTIONS in src/consensus/network.rs.
    const MAX_CONCURRENT_CONNECTIONS: usize = 64;

    let (raft, addr, server_task) = spawn_raft_server().await;
    let mut idle = Vec::with_capacity(MAX_CONCURRENT_CONNECTIONS);
    for index in 0..MAX_CONCURRENT_CONNECTIONS {
        let term = u64::try_from(index + 1).expect("term fits u64");
        let mut stream = TcpStream::connect(addr).await.expect("connect idle");
        let payload = serde_json::to_vec(&ClientRequest::Vote(vote_request(term, 2)))
            .expect("encode request");
        write_raw_frame(&mut stream, &payload)
            .await
            .expect("write request");
        let response_payload = read_raw_frame(&mut stream).await.expect("read response");
        match serde_json::from_slice::<TestResponse>(&response_payload).expect("decode response") {
            TestResponse::Vote(result) => {
                result.expect("vote response ok");
            }
        }
        idle.push(stream);
    }

    let mut extra = TcpStream::connect(addr).await.expect("connect extra");
    let payload = serde_json::to_vec(&ClientRequest::Vote(vote_request(100, 2)))
        .expect("encode extra request");
    write_raw_frame(&mut extra, &payload)
        .await
        .expect("write extra request");
    let blocked =
        tokio::time::timeout(Duration::from_millis(200), read_raw_frame(&mut extra)).await;
    assert!(
        blocked.is_err(),
        "extra connection should wait while all permits are held"
    );

    drop(idle.remove(0));
    let response_payload = tokio::time::timeout(Duration::from_secs(2), read_raw_frame(&mut extra))
        .await
        .expect("extra connection should proceed after a permit is released")
        .expect("read extra response");
    match serde_json::from_slice::<TestResponse>(&response_payload).expect("decode extra response")
    {
        TestResponse::Vote(result) => {
            result.expect("extra vote response ok");
        }
    }
    server_task.abort();
    raft.shutdown().await.expect("shutdown raft node");
}

#[tokio::test]
async fn full_snapshot_does_not_block_vote_on_shared_connection() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test server");
    let addr = listener.local_addr().expect("local address");
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_count = Arc::clone(&accepted);
    let server_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            accepted_count.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                while let Ok(payload) = read_raw_frame(&mut stream).await {
                    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&payload) else {
                        break;
                    };
                    if value.get("FullSnapshot").is_some() {
                        std::future::pending::<()>().await;
                    }
                    if value.get("Vote").is_none() {
                        break;
                    }
                    let response = vote_response_payload(Vote::new(1, 1));
                    if write_raw_frame(&mut stream, &response).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    let mut factory = TcpNetworkFactory::new([(2, addr.to_string())]);
    let mut snapshot_client = factory.new_client(2, &()).await;
    let mut vote_client = factory.new_client(2, &()).await;
    let vote: VoteOf<TypeConfig> = Vote::new(1, 1);
    let snapshot = SnapshotOf::<TypeConfig, StateMachine> {
        meta: SnapshotMetaOf::<TypeConfig> {
            last_log_id: None,
            last_membership: Default::default(),
        },
        snapshot: StateMachine::new(),
    };
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
    let cancel = async move {
        let _ = cancel_rx.await;
        ReplicationClosed::new("canceled in test")
    };
    let snapshot_task = tokio::spawn(async move {
        snapshot_client
            .full_snapshot(
                vote,
                snapshot,
                cancel,
                RPCOption::new(Duration::from_secs(5)),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while accepted.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("snapshot connection accepted");

    let vote_result = tokio::time::timeout(
        Duration::from_secs(1),
        vote_client.vote(
            vote_request(1, 10),
            RPCOption::new(Duration::from_millis(200)),
        ),
    )
    .await
    .expect("vote should not wait for snapshot")
    .expect("vote result");
    assert!(vote_result.vote_granted);

    let _ = cancel_tx.send(());
    let result = tokio::time::timeout(Duration::from_secs(1), snapshot_task)
        .await
        .expect("full_snapshot should honor cancel promptly")
        .expect("join snapshot task");
    match result {
        Err(StreamingError::Closed(_)) => {}
        other => panic!("expected closed snapshot error, got {other:?}"),
    }
    server_task.abort();
}

#[tokio::test]
async fn client_vote_times_out_using_rpc_option_soft_ttl() {
    let (addr, server_task) = spawn_stall_server().await;
    let mut factory = TcpNetworkFactory::new([(2, addr.to_string())]);
    let mut client = factory.new_client(2, &()).await;
    let started = Instant::now();
    let result = client
        .vote(
            vote_request(1, 2),
            RPCOption::new(Duration::from_millis(200)),
        )
        .await;
    let elapsed = started.elapsed();
    match result {
        Err(RPCError::Timeout(timeout)) => {
            assert_eq!(timeout.target, 2);
            assert!(timeout.timeout <= Duration::from_millis(200));
        }
        other => panic!("expected timeout error, got {other:?}"),
    }
    assert!(
        elapsed >= Duration::from_millis(100),
        "timeout should respect soft ttl, elapsed {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "timeout took too long: {elapsed:?}"
    );
    server_task.abort();
}

#[tokio::test]
async fn full_snapshot_honors_cancel_future() {
    let (addr, server_task) = spawn_stall_server().await;
    let mut factory = TcpNetworkFactory::new([(2, addr.to_string())]);
    let mut client = factory.new_client(2, &()).await;
    let vote: VoteOf<TypeConfig> = Vote::new(1, 1);
    let snapshot = SnapshotOf::<TypeConfig, StateMachine> {
        meta: SnapshotMetaOf::<TypeConfig> {
            last_log_id: None,
            last_membership: Default::default(),
        },
        snapshot: StateMachine::new(),
    };
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
    let cancel = async move {
        let _ = cancel_rx.await;
        ReplicationClosed::new("canceled in test")
    };
    let task = tokio::spawn(async move {
        client
            .full_snapshot(
                vote,
                snapshot,
                cancel,
                RPCOption::new(Duration::from_secs(5)),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = cancel_tx.send(());
    let result = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("full_snapshot should honor cancel promptly")
        .expect("join snapshot task");
    match result {
        Err(StreamingError::Closed(closed)) => {
            assert!(closed.to_string().contains("canceled in test"));
        }
        other => panic!("expected closed snapshot error, got {other:?}"),
    }
    server_task.abort();
}

#[tokio::test]
async fn append_entries_does_not_block_vote_on_shared_peer() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test server");
    let addr = listener.local_addr().expect("local address");
    let append_accepted = Arc::new(AtomicUsize::new(0));
    let append_count = Arc::clone(&append_accepted);
    let server_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let append_count = Arc::clone(&append_count);
            tokio::spawn(async move {
                while let Ok(payload) = read_raw_frame(&mut stream).await {
                    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&payload) else {
                        break;
                    };
                    if value.get("AppendEntries").is_some() {
                        append_count.fetch_add(1, Ordering::SeqCst);
                        std::future::pending::<()>().await;
                    }
                    if value.get("Vote").is_none() {
                        break;
                    }
                    let response = vote_response_payload(Vote::new(1, 1));
                    if write_raw_frame(&mut stream, &response).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    let mut factory = TcpNetworkFactory::new([(2, addr.to_string())]);
    let mut append_client = factory.new_client(2, &()).await;
    let mut vote_client = factory.new_client(2, &()).await;
    let append_task = tokio::spawn(async move {
        append_client
            .append_entries(
                openraft::raft::AppendEntriesRequest {
                    vote: Vote::new(1, 1),
                    prev_log_id: None,
                    entries: Vec::new(),
                    leader_commit: None,
                },
                RPCOption::new(Duration::from_secs(5)),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while append_accepted.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("append connection accepted");

    let vote_result = tokio::time::timeout(
        Duration::from_secs(1),
        vote_client.vote(
            vote_request(1, 10),
            RPCOption::new(Duration::from_millis(200)),
        ),
    )
    .await
    .expect("vote must not block behind stalled append_entries")
    .expect("vote result");
    assert!(vote_result.vote_granted);

    append_task.abort();
    server_task.abort();
}
