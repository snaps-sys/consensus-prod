use super::{
    LOG_META_TABLE, LOG_TABLE, TypeConfig, VOTE_TABLE, db_err, decode_json, encode_json,
    run_blocking,
};
use openraft::OptionalSend;
use openraft::alias::{EntryOf, LogIdOf, VoteOf};
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use redb::{Database, ReadableDatabase, ReadableTable};
use std::fmt::Debug;
use std::io;
use std::ops::RangeBounds;
use std::sync::Arc;

const VOTE_KEY: &str = "vote";
const LAST_PURGED_KEY: &str = "last_purged";
const COMMITTED_KEY: &str = "committed";

/// durable `redb`-backed Raft log and vote store.
#[derive(Clone)]
pub struct LogStore {
    db: Arc<Database>,
}

impl LogStore {
    pub(crate) fn new(db: Arc<Database>) -> Self {
        Self { db }
    }
}

fn read_opt_json<T: serde::de::DeserializeOwned>(
    table: &redb::ReadOnlyTable<&str, &[u8]>,
    key: &str,
) -> io::Result<Option<T>> {
    table
        .get(key)
        .map_err(db_err)?
        .map(|guard| decode_json(guard.value()))
        .transpose()
}

fn read_opt_json_rw<T: serde::de::DeserializeOwned>(
    table: &redb::Table<'_, &str, &[u8]>,
    key: &str,
) -> io::Result<Option<T>> {
    table
        .get(key)
        .map_err(db_err)?
        .map(|guard| decode_json(guard.value()))
        .transpose()
}

fn read_last_log_id(
    table: &redb::ReadOnlyTable<u64, &[u8]>,
) -> io::Result<Option<LogIdOf<TypeConfig>>> {
    table
        .last()
        .map_err(db_err)?
        .map(|(_, guard)| {
            let entry: EntryOf<TypeConfig> = decode_json(guard.value())?;
            Ok(entry.log_id)
        })
        .transpose()
}

fn read_last_log_id_rw(
    table: &redb::Table<'_, u64, &[u8]>,
) -> io::Result<Option<LogIdOf<TypeConfig>>> {
    table
        .last()
        .map_err(db_err)?
        .map(|(_, guard)| {
            let entry: EntryOf<TypeConfig> = decode_json(guard.value())?;
            Ok(entry.log_id)
        })
        .transpose()
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<TypeConfig>>, io::Error> {
        let start = range.start_bound().cloned();
        let end = range.end_bound().cloned();
        let db = Arc::clone(&self.db);
        run_blocking(move || {
            let read_txn = db.begin_read().map_err(db_err)?;
            let table = read_txn.open_table(LOG_TABLE).map_err(db_err)?;
            let mut entries = Vec::new();
            let iter = table.range((start, end)).map_err(db_err)?;
            for item in iter {
                let (_, value) = item.map_err(db_err)?;
                entries.push(decode_json(value.value())?);
            }
            Ok(entries)
        })
        .await
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<TypeConfig>>, io::Error> {
        let db = Arc::clone(&self.db);
        run_blocking(move || {
            let read_txn = db.begin_read().map_err(db_err)?;
            let table = read_txn.open_table(VOTE_TABLE).map_err(db_err)?;
            read_opt_json(&table, VOTE_KEY)
        })
        .await
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        let db = Arc::clone(&self.db);
        run_blocking(move || {
            let read_txn = db.begin_read().map_err(db_err)?;
            let meta = read_txn.open_table(LOG_META_TABLE).map_err(db_err)?;
            let logs = read_txn.open_table(LOG_TABLE).map_err(db_err)?;
            let last_purged = read_opt_json(&meta, LAST_PURGED_KEY)?;
            let last_log_id = read_last_log_id(&logs)?.or(last_purged);
            Ok(LogState {
                last_purged_log_id: last_purged,
                last_log_id,
            })
        })
        .await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> Result<(), io::Error> {
        let encoded = encode_json(vote)?;
        let db = Arc::clone(&self.db);
        run_blocking(move || {
            let write_txn = db.begin_write().map_err(db_err)?;
            {
                let mut table = write_txn.open_table(VOTE_TABLE).map_err(db_err)?;
                table.insert(VOTE_KEY, encoded.as_slice()).map_err(db_err)?;
            }
            write_txn.commit().map_err(db_err)
        })
        .await
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        let encoded = committed.as_ref().map(encode_json).transpose()?;
        let db = Arc::clone(&self.db);
        run_blocking(move || {
            let write_txn = db.begin_write().map_err(db_err)?;
            {
                let mut table = write_txn.open_table(LOG_META_TABLE).map_err(db_err)?;
                match encoded {
                    Some(bytes) => {
                        table
                            .insert(COMMITTED_KEY, bytes.as_slice())
                            .map_err(db_err)?;
                    }
                    None => {
                        table.remove(COMMITTED_KEY).map_err(db_err)?;
                    }
                }
            }
            write_txn.commit().map_err(db_err)
        })
        .await
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<TypeConfig>>, io::Error> {
        let db = Arc::clone(&self.db);
        run_blocking(move || {
            let read_txn = db.begin_read().map_err(db_err)?;
            let table = read_txn.open_table(LOG_META_TABLE).map_err(db_err)?;
            read_opt_json(&table, COMMITTED_KEY)
        })
        .await
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<EntryOf<TypeConfig>> = entries.into_iter().collect();
        let db = Arc::clone(&self.db);
        let result = run_blocking(move || {
            let write_txn = db.begin_write().map_err(db_err)?;
            {
                let meta = write_txn.open_table(LOG_META_TABLE).map_err(db_err)?;
                let mut logs = write_txn.open_table(LOG_TABLE).map_err(db_err)?;
                // raft only checks the last log id, so a gap would corrupt recovery
                let last_purged: Option<LogIdOf<TypeConfig>> =
                    read_opt_json_rw(&meta, LAST_PURGED_KEY)?;
                let mut expected = read_last_log_id_rw(&logs)?
                    .and_then(|id| id.index().checked_add(1))
                    .or_else(|| last_purged.and_then(|id| id.index().checked_add(1)));

                let mut encoded_entries = Vec::with_capacity(entries.len());
                for entry in &entries {
                    let index = entry.log_id.index();
                    if let Some(expected_index) = expected
                        && index != expected_index
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("log gap: expected index {expected_index}, got {index}"),
                        ));
                    }
                    expected = index.checked_add(1);
                    encoded_entries.push((index, encode_json(entry)?));
                }

                for (index, bytes) in encoded_entries {
                    logs.insert(index, bytes.as_slice()).map_err(db_err)?;
                }
            }
            write_txn.commit().map_err(db_err)
        })
        .await;
        match result {
            Ok(()) => {
                callback.io_completed(Ok(()));
                Ok(())
            }
            Err(error) => {
                callback.io_completed(Err(io::Error::new(error.kind(), error.to_string())));
                Err(error)
            }
        }
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        let db = Arc::clone(&self.db);
        run_blocking(move || {
            let write_txn = db.begin_write().map_err(db_err)?;
            {
                let mut logs = write_txn.open_table(LOG_TABLE).map_err(db_err)?;
                match last_log_id {
                    Some(log_id) => {
                        let keep_through = log_id.index();
                        logs.retain(|index, _| index <= keep_through)
                            .map_err(db_err)?;
                    }
                    None => {
                        logs.retain(|_, _| false).map_err(db_err)?;
                    }
                }
            }
            write_txn.commit().map_err(db_err)
        })
        .await
    }

    async fn purge(&mut self, log_id: LogIdOf<TypeConfig>) -> Result<(), io::Error> {
        let encoded_purged = encode_json(&log_id)?;
        let db = Arc::clone(&self.db);
        run_blocking(move || {
            let write_txn = db.begin_write().map_err(db_err)?;
            {
                let mut meta = write_txn.open_table(LOG_META_TABLE).map_err(db_err)?;
                let last_purged: Option<LogIdOf<TypeConfig>> =
                    read_opt_json_rw(&meta, LAST_PURGED_KEY)?;
                if last_purged.is_some_and(|purged| purged > log_id) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "purge behind last purged log id",
                    ));
                }
                let mut logs = write_txn.open_table(LOG_TABLE).map_err(db_err)?;
                let purge_through = log_id.index();
                logs.retain(|index, _| index > purge_through)
                    .map_err(db_err)?;
                meta.insert(LAST_PURGED_KEY, encoded_purged.as_slice())
                    .map_err(db_err)?;
            }
            write_txn.commit().map_err(db_err)
        })
        .await
    }
}
