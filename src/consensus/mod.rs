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
use redb::{Database, ReadableTable, TableDefinition};
use serde::{Serialize, de::DeserializeOwned};
use std::io;
use std::path::Path;
use std::sync::Arc;

pub use log_store::LogStore;
pub use network::{NetworkFactory, NodeRegistry, TcpNetworkFactory, TcpRpcServer};
pub use state_machine::StateMachineStore;

pub(crate) const VOTE_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_vote");
pub(crate) const LOG_META_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_meta");
pub(crate) const LOG_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_logs");
pub(crate) const SM_META_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("sm_meta");
pub(crate) const SM_JOBS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("sm_jobs");
pub(crate) const SM_SNAPSHOT_TABLE: TableDefinition<&str, &[u8]> =
    TableDefinition::new("sm_snapshot");

pub(crate) fn db_err(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}

pub(crate) fn encode_json<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(db_err)
}

pub(crate) fn decode_json<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    serde_json::from_slice(bytes).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

pub(crate) fn read_opt_json<T: DeserializeOwned>(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
    key: &str,
) -> io::Result<Option<T>> {
    table
        .get(key)
        .map_err(db_err)?
        .map(|guard| decode_json(guard.value()))
        .transpose()
}

pub(crate) async fn run_blocking<T, F>(task: F) -> io::Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> io::Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(task)
        .await
        .map_err(|error| io::Error::other(format!("storage task failed: {error}")))?
}

/// opens (or creates) the shared durable `redb` database and returns Raft stores.
///
/// # Errors
/// returns an I/O error if the parent directory cannot be created, the database fails to open,
/// or persisted state cannot be decoded.
pub fn open_stores(path: &Path) -> io::Result<(LogStore, StateMachineStore)> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let db = Database::create(path).map_err(db_err)?;
    let write_txn = db.begin_write().map_err(db_err)?;
    write_txn.open_table(VOTE_TABLE).map_err(db_err)?;
    write_txn.open_table(LOG_META_TABLE).map_err(db_err)?;
    write_txn.open_table(LOG_TABLE).map_err(db_err)?;
    write_txn.open_table(SM_META_TABLE).map_err(db_err)?;
    write_txn.open_table(SM_JOBS_TABLE).map_err(db_err)?;
    write_txn.open_table(SM_SNAPSHOT_TABLE).map_err(db_err)?;
    write_txn.commit().map_err(db_err)?;

    let db = Arc::new(db);
    let log_store = LogStore::new(Arc::clone(&db));
    let state_machine = StateMachineStore::open(db)?;
    Ok((log_store, state_machine))
}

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
