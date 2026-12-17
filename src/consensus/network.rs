use super::{Raft, TypeConfig};

use crate::state::StateMachine;
use openraft::alias::VoteOf;
use openraft::errors::{RPCError, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

/// in-process map from node id to raft handle.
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

    // shortcut: in-process snapshot install ignores cancellation, use a cancellable transport for remote snapshots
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
