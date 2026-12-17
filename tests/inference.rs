use consensus_rs::inference::v1;
use consensus_rs::inference::v1::inference_server::{Inference, InferenceServer};
use consensus_rs::inference::{InferenceError, WorkerClient};
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::task::JoinHandle;

struct SlowWorker;

#[tonic::async_trait]
impl Inference for SlowWorker {
    async fn infer(
        &self,
        _request: tonic::Request<v1::InferRequest>,
    ) -> Result<tonic::Response<v1::InferResponse>, tonic::Status> {
        tokio::time::sleep(Duration::from_secs(10)).await;
        Err(tonic::Status::unavailable("slow worker finished"))
    }
}

fn unique_socket() -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "consensus-inference-{}-{}.sock",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

async fn spawn_slow_worker(path: PathBuf) -> JoinHandle<()> {
    let listener = tokio::net::UnixListener::bind(&path).expect("bind worker socket");
    let incoming = futures_util::stream::unfold(listener, |listener| async move {
        match listener.accept().await {
            Ok((stream, _)) => Some((Ok::<_, std::io::Error>(stream), listener)),
            Err(error) => Some((Err(error), listener)),
        }
    });
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(InferenceServer::new(SlowWorker))
            .serve_with_incoming(incoming)
            .await;
    })
}

async fn remove_file(path: &Path) {
    let _ = tokio::fs::remove_file(path).await;
}

#[tokio::test]
async fn timed_out_infer_is_retryable() {
    let socket = unique_socket();
    let server = spawn_slow_worker(socket.clone()).await;
    let client = WorkerClient::connect(NonZeroU16::new(1).expect("worker id"), socket.clone())
        .await
        .expect("connect worker");
    let request = v1::InferRequest {
        request_id: 1,
        cut: 0,
        shape: vec![1, 1],
        dtype: v1::DType::DtypeFloat32 as i32,
        payload: 1.0f32.to_le_bytes().to_vec(),
        part: v1::Part::Unspecified as i32,
    };
    let error = client
        .infer(request, Duration::from_millis(100))
        .await
        .expect_err("slow worker should time out");
    assert!(
        matches!(&error, InferenceError::Status(status) if status.code() == tonic::Code::Cancelled),
        "expected cancelled timeout status, got {error:?}"
    );
    assert_eq!(error.failure(), None);
    server.abort();
    let _ = server.await;
    remove_file(&socket).await;
}
