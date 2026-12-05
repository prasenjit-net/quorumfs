//! One copy of one partition: every cache's entries in it, plus the session table that
//! makes resent commands apply once. Deterministic and synchronous; the node drives it.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::config::CacheVersion;

/// Recent command results kept per partition copy, for resent commands.
pub(crate) const SESSION_CAPACITY: usize = 8192;

/// A command's outcome, as the client sees it. Kept in the session table.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteResult {
    /// Written with this version.
    Written(CacheVersion),
    /// Deleted; `false` if the key was absent.
    Deleted(bool),
    /// `put_if` found this version instead.
    Mismatch(Option<CacheVersion>),
}

/// A write command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteOp {
    /// Write `value`.
    Put {
        /// The key.
        key: Vec<u8>,
        /// The value.
        value: Vec<u8>,
        /// Time to live; the cache's default if `None`.
        ttl_ms: Option<u64>,
    },
    /// Write `value` if the key's version is `expected` (`None`: absent).
    PutIf {
        /// The key.
        key: Vec<u8>,
        /// The version expected.
        expected: Option<CacheVersion>,
        /// The value.
        value: Vec<u8>,
        /// Time to live; the cache's default if `None`.
        ttl_ms: Option<u64>,
    },
    /// Delete the key.
    Delete {
        /// The key.
        key: Vec<u8>,
    },
}

impl WriteOp {
    /// The key written.
    pub fn key(&self) -> &[u8] {
        match self {
            WriteOp::Put { key, .. } | WriteOp::PutIf { key, .. } | WriteOp::Delete { key } => key,
        }
    }

    /// Key plus value, in bytes.
    pub fn entry_bytes(&self) -> u64 {
        match self {
            WriteOp::Put { key, value, .. } | WriteOp::PutIf { key, value, .. } => {
                (key.len() + value.len()) as u64
            }
            WriteOp::Delete { key } => key.len() as u64,
        }
    }
}

/// One change to a copy, as streamed from the primary to its backups.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Change {
    /// Set an entry.
    Put {
        cache: u64,
        key: Vec<u8>,
        value: Vec<u8>,
        version: CacheVersion,
        /// Time left to live, from when the change is sent.
        ttl_ms: Option<u64>,
    },
    /// Remove an entry: deleted, expired or evicted.
    Delete { cache: u64, key: Vec<u8> },
    /// Record a command's outcome.
    Session {
        client: u64,
        seq: u64,
        result: WriteResult,
    },
}

impl Change {
    /// The cache the change belongs to; `None` for session records, which every copy keeps.
    pub(crate) fn cache(&self) -> Option<u64> {
        match self {
            Change::Put { cache, .. } | Change::Delete { cache, .. } => Some(*cache),
            Change::Session { .. } => None,
        }
    }
}

/// What the primary needs to know about a cache to plan a write.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CacheLimits {
    pub(crate) id: u64,
    /// The most one copy of the partition may hold.
    pub(crate) share: u64,
    pub(crate) default_ttl: Option<Duration>,
}

#[derive(Clone, Debug)]
struct Entry {
    value: Bytes,
    version: CacheVersion,
    /// Local clock time it expires at.
    expires: Option<Duration>,
    /// Last use, for eviction.
    tick: u64,
}

impl Entry {
    fn live(&self, now: Duration) -> bool {
        self.expires.is_none_or(|at| now < at)
    }
}

#[derive(Clone, Debug, Default)]
struct CacheData {
    entries: HashMap<Bytes, Entry>,
    /// Entries by last use, oldest first.
    lru: BTreeMap<u64, Bytes>,
    /// Keys plus values held.
    bytes: u64,
}

impl CacheData {
    fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let entry = self.entries.remove(key)?;
        self.lru.remove(&entry.tick);
        self.bytes -= (key.len() + entry.value.len()) as u64;
        Some(entry)
    }

    fn insert(&mut self, key: Bytes, entry: Entry) {
        self.remove(&key);
        self.bytes += (key.len() + entry.value.len()) as u64;
        self.lru.insert(entry.tick, key.clone());
        self.entries.insert(key, entry);
    }
}

/// A snapshot entry: key, value, version, and time left to live.
type SnapshotEntry = (Vec<u8>, Vec<u8>, CacheVersion, Option<u64>);

/// A partition copy's contents, as sent to a backup that catches up.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Snapshot {
    /// Per cache, its entries.
    caches: Vec<(u64, Vec<SnapshotEntry>)>,
    sessions: Vec<((u64, u64), WriteResult)>,
}

/// One copy of a partition.
#[derive(Debug, Default)]
pub(crate) struct PartitionData {
    caches: HashMap<u64, CacheData>,
    sessions: HashMap<(u64, u64), WriteResult>,
    session_order: VecDeque<(u64, u64)>,
    tick: u64,
}

fn ttl_left(expires: Option<Duration>, now: Duration) -> Option<u64> {
    expires.map(|at| u64::try_from(at.saturating_sub(now).as_millis()).unwrap_or(u64::MAX))
}

impl PartitionData {
    fn next_tick(&mut self) -> u64 {
        self.tick += 1;
        self.tick
    }

    /// The live entry for `key`, if any. `touch` marks it used, for eviction.
    pub(crate) fn get(
        &mut self,
        cache: u64,
        key: &[u8],
        now: Duration,
        touch: bool,
    ) -> Option<(Bytes, CacheVersion)> {
        let tick = self.next_tick();
        let data = self.caches.get_mut(&cache)?;
        let entry = data.entries.get_mut(key)?;
        if !entry.live(now) {
            return None;
        }
        let found = (entry.value.clone(), entry.version);
        if touch {
            let old = std::mem::replace(&mut entry.tick, tick);
            if let Some(k) = data.lru.remove(&old) {
                data.lru.insert(tick, k);
            }
        }
        Some(found)
    }

    /// The live version of `key`, if any.
    fn version(&self, cache: u64, key: &[u8], now: Duration) -> Option<CacheVersion> {
        self.caches
            .get(&cache)?
            .entries
            .get(key)
            .filter(|e| e.live(now))
            .map(|e| e.version)
    }

    /// The recorded outcome of `(client, seq)`, if it ran.
    pub(crate) fn session(&self, client: u64, seq: u64) -> Option<WriteResult> {
        self.sessions.get(&(client, seq)).copied()
    }

    /// Bytes held for `cache`.
    pub(crate) fn bytes(&self, cache: u64) -> u64 {
        self.caches.get(&cache).map_or(0, |d| d.bytes)
    }

    /// Bytes held for every cache.
    pub(crate) fn total_bytes(&self) -> u64 {
        self.caches.values().map(|d| d.bytes).sum()
    }

    /// Entries held for `cache`, expired ones included.
    #[cfg(test)]
    pub(crate) fn len(&self, cache: u64) -> usize {
        self.caches.get(&cache).map_or(0, |d| d.entries.len())
    }

    /// Plan a write: the changes that carry it out (evictions included), and its result.
    /// Nothing changes until the changes are applied.
    pub(crate) fn plan(
        &self,
        cache: CacheLimits,
        op: &WriteOp,
        version: CacheVersion,
        now: Duration,
    ) -> (Vec<Change>, WriteResult) {
        let current = self.version(cache.id, op.key(), now);
        let (key, value, ttl_ms) = match op {
            WriteOp::Delete { key } => {
                let changes = if self
                    .caches
                    .get(&cache.id)
                    .is_some_and(|d| d.entries.contains_key(key.as_slice()))
                {
                    vec![Change::Delete {
                        cache: cache.id,
                        key: key.clone(),
                    }]
                } else {
                    Vec::new()
                };
                return (changes, WriteResult::Deleted(current.is_some()));
            }
            WriteOp::PutIf { expected, .. } if *expected != current => {
                return (Vec::new(), WriteResult::Mismatch(current));
            }
            WriteOp::Put { key, value, ttl_ms }
            | WriteOp::PutIf {
                key, value, ttl_ms, ..
            } => (key, value, *ttl_ms),
        };
        let ttl_ms = ttl_ms.or_else(|| {
            cache
                .default_ttl
                .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        });
        let mut changes = Vec::new();
        // Evict the least recently used entries until the new one fits the copy's share.
        if let Some(data) = self.caches.get(&cache.id) {
            let replaced = data
                .entries
                .get(key.as_slice())
                .map_or(0, |e| (key.len() + e.value.len()) as u64);
            let mut held = data.bytes - replaced + (key.len() + value.len()) as u64;
            for victim in data.lru.values() {
                if held <= cache.share {
                    break;
                }
                if victim.as_ref() == key.as_slice() {
                    continue;
                }
                let size = (victim.len() + data.entries[victim].value.len()) as u64;
                held -= size;
                changes.push(Change::Delete {
                    cache: cache.id,
                    key: victim.to_vec(),
                });
            }
        }
        changes.push(Change::Put {
            cache: cache.id,
            key: key.clone(),
            value: value.clone(),
            version,
            ttl_ms,
        });
        (changes, WriteResult::Written(version))
    }

    /// Deletes for every entry of `cache` that has expired.
    pub(crate) fn expired(&self, now: Duration) -> Vec<Change> {
        self.caches
            .iter()
            .flat_map(|(cache, data)| {
                data.entries
                    .iter()
                    .filter(|(_, e)| !e.live(now))
                    .map(|(key, _)| Change::Delete {
                        cache: *cache,
                        key: key.to_vec(),
                    })
            })
            .collect()
    }

    /// Apply changes in order, at local time `now`.
    pub(crate) fn apply(&mut self, changes: &[Change], now: Duration) {
        for change in changes {
            match change {
                Change::Put {
                    cache,
                    key,
                    value,
                    version,
                    ttl_ms,
                } => {
                    let tick = self.next_tick();
                    let entry = Entry {
                        value: Bytes::copy_from_slice(value),
                        version: *version,
                        expires: ttl_ms.map(|ms| now + Duration::from_millis(ms)),
                        tick,
                    };
                    self.caches
                        .entry(*cache)
                        .or_default()
                        .insert(Bytes::copy_from_slice(key), entry);
                }
                Change::Delete { cache, key } => {
                    if let Some(data) = self.caches.get_mut(cache) {
                        data.remove(key);
                    }
                }
                Change::Session {
                    client,
                    seq,
                    result,
                } => {
                    if self.sessions.insert((*client, *seq), *result).is_none() {
                        self.session_order.push_back((*client, *seq));
                        while self.session_order.len() > SESSION_CAPACITY {
                            if let Some(old) = self.session_order.pop_front() {
                                self.sessions.remove(&old);
                            }
                        }
                    }
                }
            }
        }
    }

    /// Drop every cache not in `keep`.
    pub(crate) fn retain_caches(&mut self, keep: impl Fn(u64) -> bool) {
        self.caches.retain(|id, _| keep(*id));
    }

    /// This copy's contents for a backup that keeps the caches `wanted` selects.
    pub(crate) fn snapshot(&self, now: Duration, wanted: impl Fn(u64) -> bool) -> Snapshot {
        let mut caches: Vec<_> = self
            .caches
            .iter()
            .filter(|(id, _)| wanted(**id))
            .map(|(id, data)| {
                let mut entries: Vec<_> = data
                    .lru
                    .values()
                    .map(|key| {
                        let e = &data.entries[key];
                        (
                            key.to_vec(),
                            e.value.to_vec(),
                            e.version,
                            ttl_left(e.expires, now),
                        )
                    })
                    .filter(|(_, _, _, ttl)| *ttl != Some(0))
                    .collect();
                entries.shrink_to_fit();
                (*id, entries)
            })
            .collect();
        caches.sort_by_key(|(id, _)| *id);
        let sessions = self
            .session_order
            .iter()
            .filter_map(|k| self.sessions.get(k).map(|r| (*k, *r)))
            .collect();
        Snapshot { caches, sessions }
    }

    /// Replace the contents with `snapshot`, at local time `now`.
    pub(crate) fn restore(snapshot: Snapshot, now: Duration) -> Self {
        let mut data = PartitionData::default();
        for (cache, entries) in snapshot.caches {
            // Oldest first, so the restored order of use matches the primary's.
            let changes: Vec<Change> = entries
                .into_iter()
                .map(|(key, value, version, ttl_ms)| Change::Put {
                    cache,
                    key,
                    value,
                    version,
                    ttl_ms,
                })
                .collect();
            data.apply(&changes, now);
        }
        let sessions: Vec<Change> = snapshot
            .sessions
            .into_iter()
            .map(|((client, seq), result)| Change::Session {
                client,
                seq,
                result,
            })
            .collect();
        data.apply(&sessions, now);
        data
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CACHE: u64 = 7;

    fn limits(share: u64) -> CacheLimits {
        CacheLimits {
            id: CACHE,
            share,
            default_ttl: None,
        }
    }

    fn v(seq: u64) -> CacheVersion {
        CacheVersion { epoch: 1, seq }
    }

    fn put(key: &str, value: &str) -> WriteOp {
        WriteOp::Put {
            key: key.into(),
            value: value.into(),
            ttl_ms: None,
        }
    }

    fn write(
        d: &mut PartitionData,
        l: CacheLimits,
        op: WriteOp,
        seq: u64,
        now: Duration,
    ) -> WriteResult {
        let (changes, result) = d.plan(l, &op, v(seq), now);
        d.apply(&changes, now);
        result
    }

    #[test]
    fn put_if_compares_versions_and_absence() {
        let mut d = PartitionData::default();
        let l = limits(1 << 20);
        let now = Duration::ZERO;
        let create = |expected| WriteOp::PutIf {
            key: "k".into(),
            expected,
            value: "x".into(),
            ttl_ms: None,
        };
        assert_eq!(
            write(&mut d, l, create(None), 1, now),
            WriteResult::Written(v(1))
        );
        assert_eq!(
            write(&mut d, l, create(None), 2, now),
            WriteResult::Mismatch(Some(v(1)))
        );
        assert_eq!(
            write(&mut d, l, create(Some(v(1))), 3, now),
            WriteResult::Written(v(3))
        );
        assert_eq!(
            write(&mut d, l, WriteOp::Delete { key: "k".into() }, 4, now),
            WriteResult::Deleted(true)
        );
        assert_eq!(
            write(&mut d, l, WriteOp::Delete { key: "k".into() }, 5, now),
            WriteResult::Deleted(false)
        );
        assert_eq!(d.get(CACHE, b"k", now, true), None);
    }

    #[test]
    fn eviction_keeps_the_copy_within_its_share() {
        let mut d = PartitionData::default();
        let l = limits(10);
        let now = Duration::ZERO;
        // Each entry is 1 + 3 = 4 bytes: two fit, a third evicts the least recently used.
        write(&mut d, l, put("a", "aaa"), 1, now);
        write(&mut d, l, put("b", "bbb"), 2, now);
        assert!(d.get(CACHE, b"a", now, true).is_some()); // a is now newer than b
        write(&mut d, l, put("c", "ccc"), 3, now);
        assert_eq!(d.bytes(CACHE), 8);
        assert!(
            d.get(CACHE, b"b", now, false).is_none(),
            "b was least recently used"
        );
        assert!(d.get(CACHE, b"a", now, false).is_some());
        // Overwriting in place doesn't evict.
        write(&mut d, l, put("c", "cc"), 4, now);
        assert_eq!(d.bytes(CACHE), 7);
        assert_eq!(d.len(CACHE), 2);
    }

    #[test]
    fn entries_expire_and_snapshots_carry_time_left() {
        let mut d = PartitionData::default();
        let l = limits(1 << 20);
        let at = |ms| Duration::from_millis(ms);
        write(
            &mut d,
            l,
            WriteOp::Put {
                key: "t".into(),
                value: "v".into(),
                ttl_ms: Some(100),
            },
            1,
            at(0),
        );
        write(&mut d, l, put("p", "v"), 2, at(0));
        d.apply(
            &[Change::Session {
                client: 9,
                seq: 1,
                result: WriteResult::Written(v(2)),
            }],
            at(0),
        );
        // A backup restoring at its own time 1000 keeps the 40 ms that were left.
        let restored = PartitionData::restore(d.snapshot(at(60), |_| true), at(1000));
        let mut restored = restored;
        assert!(restored.get(CACHE, b"t", at(1039), false).is_some());
        assert!(restored.get(CACHE, b"t", at(1040), false).is_none());
        assert_eq!(restored.session(9, 1), Some(WriteResult::Written(v(2))));
        assert_eq!(d.expired(at(100)).len(), 1);
        assert!(d.expired(at(99)).is_empty());
    }

    #[test]
    fn the_session_table_is_bounded() {
        let mut d = PartitionData::default();
        for seq in 0..(SESSION_CAPACITY as u64 + 10) {
            d.apply(
                &[Change::Session {
                    client: 1,
                    seq,
                    result: WriteResult::Deleted(false),
                }],
                Duration::ZERO,
            );
        }
        assert_eq!(d.session(1, 0), None);
        assert!(d.session(1, SESSION_CAPACITY as u64 + 9).is_some());
    }
}
