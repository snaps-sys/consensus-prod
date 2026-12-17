use super::TypeConfig;
use openraft::OptionalSend;
use openraft::alias::{EntryOf, LogIdOf, VoteOf};
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io;
use std::ops::RangeBounds;
use std::sync::{Arc, Mutex, MutexGuard};

/// in-memory raft log and vote store.
#[derive(Clone, Default)]
pub struct LogStore {
    inner: Arc<Mutex<LogStoreInner>>,
}

#[derive(Default)]
struct LogStoreInner {
    vote: Option<VoteOf<TypeConfig>>,
    log: BTreeMap<u64, EntryOf<TypeConfig>>,
    last_purged: Option<LogIdOf<TypeConfig>>,
    committed: Option<LogIdOf<TypeConfig>>,
}

impl LogStore {
    fn lock(&self) -> io::Result<MutexGuard<'_, LogStoreInner>> {
        self.inner
            .lock()
            .map_err(|_| io::Error::other("log store lock poisoned"))
    }

    fn append_entries(&mut self, entries: Vec<EntryOf<TypeConfig>>) -> io::Result<()> {
        let mut inner = self.lock()?;
        // raft only checks the last log id, so a gap would corrupt recovery
        let mut expected = inner
            .log
            .last_key_value()
            .and_then(|(index, _)| index.checked_add(1))
            .or_else(|| inner.last_purged.and_then(|id| id.index().checked_add(1)));

        for entry in &entries {
            let index = entry.log_id.index();
            if let Some(expected) = expected
                && index != expected
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("log gap: expected index {expected}, got {index}"),
                ));
            }
            expected = index.checked_add(1);
        }

        for entry in entries {
            inner.log.insert(entry.log_id.index(), entry);
        }
        Ok(())
    }
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<TypeConfig>>, io::Error> {
        let inner = self.lock()?;
        Ok(inner
            .log
            .range(range)
            .map(|(_, entry)| entry.clone())
            .collect())
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<TypeConfig>>, io::Error> {
        Ok(self.lock()?.vote)
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        let inner = self.lock()?;
        let last_log_id = inner
            .log
            .last_key_value()
            .map(|(_, entry)| entry.log_id)
            .or(inner.last_purged);
        Ok(LogState {
            last_purged_log_id: inner.last_purged,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> Result<(), io::Error> {
        self.lock()?.vote = Some(*vote);
        Ok(())
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        self.lock()?.committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<TypeConfig>>, io::Error> {
        Ok(self.lock()?.committed)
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
        let entries = entries.into_iter().collect();
        self.append_entries(entries)?;
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        let mut inner = self.lock()?;
        if let Some(last_log_id) = last_log_id {
            inner.log.retain(|index, _| *index <= last_log_id.index());
        } else {
            inner.log.clear();
        }
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<TypeConfig>) -> Result<(), io::Error> {
        let mut inner = self.lock()?;
        if inner.last_purged.is_some_and(|purged| purged > log_id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "purge behind last purged log id",
            ));
        }
        inner.log.retain(|index, _| *index > log_id.index());
        inner.last_purged = Some(log_id);
        Ok(())
    }
}
