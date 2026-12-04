use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io;
use std::ops::RangeBounds;
use std::sync::{Arc, Mutex, MutexGuard};

use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogStorage};
use openraft::{EntryPayload, LogState, OptionalSend, RaftLogReader};

use crate::{Entry, GroupConfig, LogId, Vote};

/// The Raft log of one group on one node, in memory: entries, the vote and the committed
/// log id. Writes complete as soon as they are in memory.
///
/// It counts the bytes of unpurged entries, so the group can snapshot (and purge) before
/// the log grows past its cap.
#[derive(Clone, Debug, Default)]
pub struct MemLogStore {
    inner: Arc<Mutex<LogInner>>,
}

#[derive(Debug, Default)]
struct LogInner {
    last_purged: Option<LogId>,
    log: BTreeMap<u64, Entry>,
    committed: Option<LogId>,
    vote: Option<Vote>,
    bytes: usize,
}

/// Approximate memory held by an entry.
fn entry_bytes(entry: &Entry) -> usize {
    const OVERHEAD: usize = 64;
    OVERHEAD
        + match &entry.payload {
            EntryPayload::Normal(command) => command.0.len(),
            EntryPayload::Blank | EntryPayload::Membership(_) => 0,
        }
}

impl MemLogStore {
    /// An empty log.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, LogInner> {
        self.inner.lock().expect("log lock")
    }

    /// Bytes held by unpurged entries.
    pub fn bytes(&self) -> usize {
        self.lock().bytes
    }

    /// The commands after index `after` (all of them if `None`), with their indexes.
    pub(crate) fn normal_after(&self, after: Option<u64>) -> Vec<(u64, Vec<u8>)> {
        let start = after.map_or(0, |i| i + 1);
        self.lock()
            .log
            .range(start..)
            .filter_map(|(index, e)| match &e.payload {
                EntryPayload::Normal(command) => Some((*index, command.0.clone())),
                EntryPayload::Blank | EntryPayload::Membership(_) => None,
            })
            .collect()
    }

    fn remove_range(inner: &mut LogInner, range: impl RangeBounds<u64>) {
        let keys: Vec<u64> = inner.log.range(range).map(|(k, _)| *k).collect();
        for k in keys {
            if let Some(e) = inner.log.remove(&k) {
                inner.bytes -= entry_bytes(&e);
            }
        }
    }
}

impl RaftLogReader<GroupConfig> for MemLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, io::Error> {
        Ok(self
            .lock()
            .log
            .range(range)
            .map(|(_, e)| e.clone())
            .collect())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        Ok(self.lock().vote)
    }
}

impl RaftLogStorage<GroupConfig> for MemLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<GroupConfig>, io::Error> {
        let inner = self.lock();
        let last = inner
            .log
            .values()
            .next_back()
            .map(|e| e.log_id())
            .or(inner.last_purged);
        Ok(LogState {
            last_purged_log_id: inner.last_purged,
            last_log_id: last,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        self.lock().vote = Some(*vote);
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), io::Error> {
        self.lock().committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, io::Error> {
        Ok(self.lock().committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<GroupConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        {
            let mut inner = self.lock();
            for entry in entries {
                inner.bytes += entry_bytes(&entry);
                if let Some(old) = inner.log.insert(entry.index(), entry) {
                    inner.bytes -= entry_bytes(&old);
                }
            }
        }
        // In memory is as durable as this store gets.
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), io::Error> {
        let start = last_log_id.map_or(0, |id| id.index() + 1);
        Self::remove_range(&mut self.lock(), start..);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        let mut inner = self.lock();
        if inner.last_purged.as_ref() > Some(&log_id) {
            return Err(io::Error::other(format!(
                "purge to {log_id} goes backwards from {:?}",
                inner.last_purged
            )));
        }
        inner.last_purged = Some(log_id);
        Self::remove_range(&mut inner, ..=log_id.index());
        Ok(())
    }
}
