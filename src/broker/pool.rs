use crate::broker::BrokerError;
use crate::inference::{INFERENCE_SERVICE, WorkerClient};
use futures_util::future::join_all;
use std::collections::BTreeMap;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;

/// configured worker clients keyed by worker id, sorted for deterministic routing.
pub struct WorkerPool {
    clients: BTreeMap<NonZeroU16, Arc<WorkerClient>>,
}

impl WorkerPool {
    /// # Errors
    /// returns an error when two clients share a worker id.
    pub fn new(clients: impl IntoIterator<Item = WorkerClient>) -> Result<Self, BrokerError> {
        let mut map = BTreeMap::new();
        for client in clients {
            let worker_id = client.worker_id();
            if map.insert(worker_id, Arc::new(client)).is_some() {
                return Err(BrokerError::DuplicateWorker(worker_id));
            }
        }
        Ok(Self { clients: map })
    }

    #[must_use]
    pub fn client(&self, worker_id: NonZeroU16) -> Option<&Arc<WorkerClient>> {
        self.clients.get(&worker_id)
    }

    /// checks grpc health for every worker and returns the serving ids in id order.
    pub async fn healthy_workers(&self, timeout: Duration) -> Vec<NonZeroU16> {
        let checks = self.clients.values().map(|client| async move {
            client
                .check_health(INFERENCE_SERVICE, timeout)
                .await
                .is_ok()
                .then_some(client.worker_id())
        });
        join_all(checks).await.into_iter().flatten().collect()
    }
}
