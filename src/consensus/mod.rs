#![allow(clippy::unused_async_trait_impl)]

mod log_store;
mod network;
mod state_machine;

use crate::error::ApplyError;
use crate::id::{LogIndex, Term};
use crate::state::Log;
use crate::types::entry::{EntryContext, LeaseToken};
use crate::types::outcome::Reply;
use openraft::alias::LogIdOf;
use openraft::vote::RaftLeaderId;

pub use log_store::LogStore;
pub use network::{NetworkFactory, NodeRegistry, TcpNetworkFactory, TcpRpcServer};
pub use state_machine::StateMachineStore;

openraft::declare_raft_types!(
    pub TypeConfig:
        D = Log,
        R = Option<Result<Reply, ApplyError>>,
        Node = (),
);

pub type Raft = openraft::Raft<TypeConfig, StateMachineStore>;

fn entry_context(log_id: LogIdOf<TypeConfig>) -> Result<EntryContext, ApplyError> {
    // normal entries should be nonzero; zero is reported as an apply error instead of panicking
    let term = Term::try_from(log_id.committed_leader_id().term())
        .map_err(|_| ApplyError::InvalidEntryContext)?;
    let index = LogIndex::try_from(log_id.index()).map_err(|_| ApplyError::InvalidEntryContext)?;
    Ok(EntryContext::new(term, index))
}

impl TryFrom<LogIdOf<TypeConfig>> for LeaseToken {
    type Error = ApplyError;

    fn try_from(log_id: LogIdOf<TypeConfig>) -> Result<Self, Self::Error> {
        entry_context(log_id).map(Self::from)
    }
}
