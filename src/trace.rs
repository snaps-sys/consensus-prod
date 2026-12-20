//! Optional non-blocking JSONL trace emitter gated behind `CONSENSUS_TRACE_FILE`.
/// we need a refactor to a more modular design, but this is a quick and dirty implementation for now.
use serde_json::json;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

const DEFAULT_CHANNEL_CAPACITY: usize = 1024;

struct TraceSender {
    tx: mpsc::Sender<String>,
    dropped: Arc<AtomicU64>,
    node_id: Option<u64>,
}

impl TraceSender {
    fn emit(&self, line: String) {
        if self.tx.try_send(line).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn emit_value(&self, mut value: serde_json::Value) {
        if let Some(obj) = value.as_object_mut() {
            if let Some(node_id) = self.node_id {
                obj.insert("node_id".into(), json!(node_id));
                obj.insert("source".into(), json!(format!("node-{node_id}")));
            } else {
                obj.insert("source".into(), json!("node"));
            }
        }
        self.emit(value.to_string());
    }

    #[cfg(test)]
    fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

static GLOBAL_TRACE: OnceLock<TraceSender> = OnceLock::new();

pub struct TraceGuard {
    shutdown_tx: Option<oneshot::Sender<()>>,
    writer_task: JoinHandle<std::io::Result<()>>,
    dropped: Arc<AtomicU64>,
}

impl TraceGuard {
    /// Signals the background writer to drain pending events, write the drop count, and flush.
    ///
    /// # Errors
    /// Returns an I/O error if flushing or writing to the trace file failed.
    pub async fn shutdown(mut self) -> std::io::Result<()> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.writer_task
            .await
            .map_err(|error| std::io::Error::other(format!("trace writer task failed: {error}")))?
    }

    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

fn ts_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
        })
}

fn format_dropped_line(count: u64, node_id: Option<u64>) -> String {
    let mut value = json!({
        "ts_us": ts_us(),
        "event": "dropped",
        "count": count,
    });
    if let Some(obj) = value.as_object_mut() {
        if let Some(id) = node_id {
            obj.insert("node_id".into(), json!(id));
            obj.insert("source".into(), json!(format!("node-{id}")));
        } else {
            obj.insert("source".into(), json!("node"));
        }
    }
    value.to_string()
}

fn spawn_writer(
    file: tokio::fs::File,
    mut rx: mpsc::Receiver<String>,
    mut shutdown_rx: oneshot::Receiver<()>,
    dropped: Arc<AtomicU64>,
    node_id: Option<u64>,
) -> JoinHandle<std::io::Result<()>> {
    tokio::spawn(async move {
        let mut writer = BufWriter::new(file);
        loop {
            tokio::select! {
                biased;
                maybe_line = rx.recv() => {
                    match maybe_line {
                        Some(line) => {
                            writer.write_all(line.as_bytes()).await?;
                            writer.write_all(b"\n").await?;
                            if rx.is_empty() {
                                writer.flush().await?;
                            }
                        }
                        None => break,
                    }
                }
                _ = &mut shutdown_rx => {
                    while let Ok(line) = rx.try_recv() {
                        writer.write_all(line.as_bytes()).await?;
                        writer.write_all(b"\n").await?;
                    }
                    break;
                }
            }
        }
        let dropped_line = format_dropped_line(dropped.load(Ordering::Relaxed), node_id);
        writer.write_all(dropped_line.as_bytes()).await?;
        writer.write_all(b"\n").await?;
        writer.flush().await
    })
}

/// Initializes the global trace emitter if `CONSENSUS_TRACE_FILE` is set and non-empty.
///
/// # Errors
/// Returns an I/O error if the trace file cannot be opened for append.
pub async fn init_from_env() -> std::io::Result<Option<TraceGuard>> {
    let Some(path) = std::env::var("CONSENSUS_TRACE_FILE")
        .ok()
        .filter(|value| !value.is_empty())
    else {
        return Ok(None);
    };
    let node_id = std::env::var("CONSENSUS_NODE_ID")
        .ok()
        .and_then(|value| value.parse::<u64>().ok());
    init_path(Path::new(&path), DEFAULT_CHANNEL_CAPACITY, node_id)
        .await
        .map(Some)
}

async fn init_path(
    path: &Path,
    capacity: usize,
    node_id: Option<u64>,
) -> std::io::Result<TraceGuard> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await?;
    let (tx, rx) = mpsc::channel(capacity);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let dropped = Arc::new(AtomicU64::new(0));
    GLOBAL_TRACE
        .set(TraceSender {
            tx,
            dropped: Arc::clone(&dropped),
            node_id,
        })
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "trace emitter already initialized",
            )
        })?;
    let writer_task = spawn_writer(file, rx, shutdown_rx, Arc::clone(&dropped), node_id);
    Ok(TraceGuard {
        shutdown_tx: Some(shutdown_tx),
        writer_task,
        dropped,
    })
}

#[must_use]
pub fn enabled() -> bool {
    GLOBAL_TRACE.get().is_some()
}

pub fn claim_job(job_id: &str, cut_k: u64, p_fail: f64) {
    let Some(sender) = GLOBAL_TRACE.get() else {
        return;
    };
    sender.emit_value(json!({
        "ts_us": ts_us(),
        "event": "claim_job",
        "job_id": job_id,
        "cut_k": cut_k,
        "p_fail": p_fail,
    }));
}

pub fn attempt(
    job_id: &str,
    worker_id: u16,
    part: &str,
    outcome: &str,
    bytes: usize,
    transfer_us: u64,
    compute_us: u64,
) {
    let Some(sender) = GLOBAL_TRACE.get() else {
        return;
    };
    sender.emit_value(json!({
        "ts_us": ts_us(),
        "event": "attempt",
        "job_id": job_id,
        "worker_id": worker_id,
        "part": part,
        "outcome": outcome,
        "bytes": bytes,
        "transfer_us": transfer_us,
        "compute_us": compute_us,
    }));
}

pub fn role_change(term: u64, role: &str) {
    let Some(sender) = GLOBAL_TRACE.get() else {
        return;
    };
    sender.emit_value(json!({
        "ts_us": ts_us(),
        "event": "role_change",
        "term": term,
        "role": role,
    }));
}

pub fn leader_change(term: u64, leader_id: Option<u64>) {
    let Some(sender) = GLOBAL_TRACE.get() else {
        return;
    };
    sender.emit_value(json!({
        "ts_us": ts_us(),
        "event": "leader_change",
        "term": term,
        "leader_id": leader_id,
    }));
}

pub fn p_fail_update(
    job_id: &str,
    prev_p_fail: f64,
    p_fail: f64,
    outcomes: usize,
    failures: usize,
) {
    let Some(sender) = GLOBAL_TRACE.get() else {
        return;
    };
    sender.emit_value(json!({
        "ts_us": ts_us(),
        "event": "p_fail_update",
        "job_id": job_id,
        "prev_p_fail": prev_p_fail,
        "p_fail": p_fail,
        "outcomes": outcomes,
        "failures": failures,
    }));
}

pub fn apply(
    log_index: u64,
    log_term: u64,
    kind: &str,
    job_id: Option<&str>,
    result: &str,
    revision: u64,
) {
    let Some(sender) = GLOBAL_TRACE.get() else {
        return;
    };
    sender.emit_value(json!({
        "ts_us": ts_us(),
        "event": "apply",
        "log_index": log_index,
        "log_term": log_term,
        "kind": kind,
        "job_id": job_id,
        "result": result,
        "revision": revision,
    }));
}

pub fn job_finished(job_id: &str, outcome: &str, reason: Option<&str>) {
    let Some(sender) = GLOBAL_TRACE.get() else {
        return;
    };
    sender.emit_value(json!({
        "ts_us": ts_us(),
        "event": "job_finished",
        "job_id": job_id,
        "outcome": outcome,
        "reason": reason,
    }));
}

pub fn callback(job_id: &str, incident_id: &str, outcome: &str, reason: Option<&str>) {
    let Some(sender) = GLOBAL_TRACE.get() else {
        return;
    };
    sender.emit_value(json!({
        "ts_us": ts_us(),
        "event": "callback",
        "job_id": job_id,
        "incident_id": incident_id,
        "outcome": outcome,
        "reason": reason,
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn try_send_counts_drops_when_channel_is_full() {
        let (tx, mut rx) = mpsc::channel(2);
        let sender = TraceSender {
            tx,
            dropped: Arc::new(AtomicU64::new(0)),
            node_id: Some(7),
        };

        sender.emit_value(json!({"event": "apply", "revision": 1}));
        sender.emit("line-2".into());
        sender.emit("line-3".into());
        sender.emit("line-4".into());

        assert_eq!(sender.dropped(), 2);
        let first: serde_json::Value =
            serde_json::from_str(&rx.try_recv().expect("first line")).expect("valid json");
        assert_eq!(first["node_id"], 7);
        assert_eq!(first["source"], "node-7");
        assert_eq!(first["event"], "apply");
        assert_eq!(rx.try_recv().ok().as_deref(), Some("line-2"));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn writer_flushes_events_and_dropped_count_on_shutdown() {
        let path =
            std::env::temp_dir().join(format!("consensus-trace-test-{}.jsonl", std::process::id()));
        let _ = tokio::fs::remove_file(&path).await;
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await
            .expect("open trace file");
        let (tx, rx) = mpsc::channel(2);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let dropped = Arc::new(AtomicU64::new(0));
        let sender = TraceSender {
            tx,
            dropped: Arc::clone(&dropped),
            node_id: None,
        };
        let writer_task = spawn_writer(file, rx, shutdown_rx, Arc::clone(&dropped), Some(3));

        sender.emit(json!({"event": "claim_job", "job_id": "j1"}).to_string());
        sender.emit(json!({"event": "claim_job", "job_id": "j2"}).to_string());
        sender.emit(json!({"event": "claim_job", "job_id": "j3"}).to_string());
        assert_eq!(sender.dropped(), 1);

        let guard = TraceGuard {
            shutdown_tx: Some(shutdown_tx),
            writer_task,
            dropped,
        };
        guard.shutdown().await.expect("shutdown trace writer");

        let contents = tokio::fs::read_to_string(&path)
            .await
            .expect("read trace file");
        let _ = tokio::fs::remove_file(&path).await;
        let lines: Vec<serde_json::Value> = contents
            .lines()
            .map(|line| serde_json::from_str(line).expect("valid jsonl"))
            .collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0]["job_id"], "j1");
        assert_eq!(lines[1]["job_id"], "j2");
        assert_eq!(lines[2]["event"], "dropped");
        assert_eq!(lines[2]["count"], 1);
        assert_eq!(lines[2]["node_id"], 3);
        assert_eq!(lines[2]["source"], "node-3");
    }

    #[tokio::test]
    async fn init_path_rejects_second_initialization() {
        let path = std::env::temp_dir().join(format!(
            "consensus-trace-double-init-{}.jsonl",
            std::process::id()
        ));
        let first = init_path(&path, 2, Some(1)).await;
        if let Ok(guard) = first {
            let err = init_path(&path, 2, Some(1))
                .await
                .err()
                .expect("second init must fail");
            assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
            guard.shutdown().await.expect("shutdown trace writer");
        } else {
            let err = first.err().expect("already initialized");
            assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        }
        let _ = tokio::fs::remove_file(&path).await;
    }
}
