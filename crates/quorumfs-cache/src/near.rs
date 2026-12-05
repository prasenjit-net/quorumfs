//! A node's near cache for one cache: entries read from primaries, kept for at most
//! `max_staleness`, dropped on invalidation, and bounded by an LRU.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use bytes::Bytes;

use crate::config::{CacheVersion, NearSpec};

#[derive(Debug)]
struct Entry {
    value: Bytes,
    version: CacheVersion,
    /// When it was read from the primary, or written here.
    at: Duration,
    tick: u64,
    partition: u32,
}

/// What the near cache knows about one partition.
#[derive(Debug, Default)]
struct Partition {
    /// The table epoch its entries were read at.
    epoch: u64,
    /// Bumped by every invalidation and own write, so a read that was in flight across one
    /// isn't kept.
    changes: u64,
    keys: HashSet<Vec<u8>>,
}

/// One cache's near entries on this node.
#[derive(Debug)]
pub(crate) struct NearStore {
    spec: NearSpec,
    entries: HashMap<Vec<u8>, Entry>,
    lru: BTreeMap<u64, Vec<u8>>,
    partitions: HashMap<u32, Partition>,
    bytes: u64,
    tick: u64,
}

/// Where a partition stood when a read or write started: passed back with its result.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Mark {
    changes: u64,
}

impl NearStore {
    pub(crate) fn new(spec: NearSpec) -> Self {
        Self {
            spec,
            entries: HashMap::new(),
            lru: BTreeMap::new(),
            partitions: HashMap::new(),
            bytes: 0,
            tick: 0,
        }
    }

    /// A fresh entry for `key`, if held.
    pub(crate) fn get(&mut self, key: &[u8], now: Duration) -> Option<(Bytes, CacheVersion)> {
        let entry = self.entries.get(key)?;
        if now.saturating_sub(entry.at) >= self.spec.max_staleness() {
            self.remove(key);
            return None;
        }
        let found = (entry.value.clone(), entry.version);
        self.touch(key);
        Some(found)
    }

    pub(crate) fn mark(&self, partition: u32) -> Mark {
        Mark {
            changes: self.partitions.get(&partition).map_or(0, |p| p.changes),
        }
    }

    /// Keep what a primary read at `epoch` returned, unless the partition changed since
    /// `mark`.
    pub(crate) fn fill(
        &mut self,
        partition: u32,
        key: &[u8],
        found: Option<(Bytes, CacheVersion)>,
        epoch: u64,
        mark: Mark,
        now: Duration,
    ) {
        let part = self.partitions.entry(partition).or_default();
        if part.changes != mark.changes || epoch < part.epoch {
            return;
        }
        if epoch > part.epoch {
            self.clear_partition(partition);
            self.partitions.entry(partition).or_default().epoch = epoch;
        }
        match found {
            Some((value, version)) => self.insert(partition, key, value, version, now),
            None => {
                self.remove(key);
            }
        }
    }

    /// This node wrote `key`: keep the value it wrote, or drop the entry if the partition
    /// changed meanwhile or the outcome is unknown.
    pub(crate) fn own_write(
        &mut self,
        partition: u32,
        key: &[u8],
        written: Option<(Bytes, CacheVersion)>,
        mark: Mark,
        now: Duration,
    ) {
        let unchanged = self.mark(partition).changes == mark.changes;
        match written {
            Some((value, version)) if unchanged => {
                self.insert(partition, key, value, version, now);
            }
            _ => {
                self.remove(key);
            }
        }
        self.partitions.entry(partition).or_default().changes += 1;
    }

    /// A primary changed `key`.
    pub(crate) fn invalidate(&mut self, partition: u32, epoch: u64, key: &[u8]) {
        let part = self.partitions.entry(partition).or_default();
        part.changes += 1;
        if epoch > part.epoch && part.epoch != 0 {
            self.clear_partition(partition);
            return;
        }
        self.remove(key);
    }

    /// The table now shows `partition` at `epoch`: entries read at another epoch go.
    pub(crate) fn on_epoch(&mut self, partition: u32, epoch: u64) {
        let Some(part) = self.partitions.get(&partition) else {
            return;
        };
        if part.epoch != epoch && !part.keys.is_empty() {
            self.clear_partition(partition);
        }
    }

    fn clear_partition(&mut self, partition: u32) {
        let Some(part) = self.partitions.get_mut(&partition) else {
            return;
        };
        part.changes += 1;
        let keys: Vec<Vec<u8>> = part.keys.drain().collect();
        for key in keys {
            self.remove(&key);
        }
    }

    fn insert(
        &mut self,
        partition: u32,
        key: &[u8],
        value: Bytes,
        version: CacheVersion,
        now: Duration,
    ) {
        self.remove(key);
        let size = (key.len() + value.len()) as u64;
        if size > self.spec.max_bytes {
            return;
        }
        while self.bytes + size > self.spec.max_bytes {
            let Some((_, oldest)) = self.lru.pop_first() else {
                break;
            };
            self.remove(&oldest);
        }
        self.tick += 1;
        self.bytes += size;
        self.lru.insert(self.tick, key.to_vec());
        self.partitions
            .entry(partition)
            .or_default()
            .keys
            .insert(key.to_vec());
        self.entries.insert(
            key.to_vec(),
            Entry {
                value,
                version,
                at: now,
                tick: self.tick,
                partition,
            },
        );
    }

    fn touch(&mut self, key: &[u8]) {
        self.tick += 1;
        let tick = self.tick;
        if let Some(entry) = self.entries.get_mut(key) {
            self.lru.remove(&entry.tick);
            entry.tick = tick;
            self.lru.insert(tick, key.to_vec());
        }
    }

    fn remove(&mut self, key: &[u8]) -> bool {
        let Some(entry) = self.entries.remove(key) else {
            return false;
        };
        self.lru.remove(&entry.tick);
        self.bytes -= (key.len() + entry.value.len()) as u64;
        if let Some(part) = self.partitions.get_mut(&entry.partition) {
            part.keys.remove(key);
        }
        true
    }

    /// Bytes held: keys plus values.
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    fn v(seq: u64) -> CacheVersion {
        CacheVersion { epoch: 1, seq }
    }

    fn store(max_bytes: u64) -> NearStore {
        NearStore::new(NearSpec {
            max_bytes,
            max_staleness_ms: 100,
        })
    }

    #[test]
    fn entries_expire_after_max_staleness() {
        let mut s = store(1024);
        let mark = s.mark(0);
        s.fill(0, b"k", Some(("a".into(), v(1))), 1, mark, MS * 10);
        assert_eq!(s.get(b"k", MS * 109), Some(("a".into(), v(1))));
        assert_eq!(s.get(b"k", MS * 110), None);
        assert_eq!(s.bytes(), 0);
    }

    #[test]
    fn a_read_in_flight_across_an_invalidation_is_not_kept() {
        let mut s = store(1024);
        let mark = s.mark(0);
        s.invalidate(0, 1, b"k");
        s.fill(0, b"k", Some(("old".into(), v(1))), 1, mark, MS);
        assert_eq!(s.get(b"k", MS), None);
        // The same race with an own write.
        let mark = s.mark(0);
        s.own_write(0, b"k", Some(("mine".into(), v(2))), s.mark(0), MS);
        s.fill(0, b"k", Some(("old".into(), v(1))), 1, mark, MS);
        assert_eq!(s.get(b"k", MS), Some(("mine".into(), v(2))));
    }

    #[test]
    fn a_new_epoch_drops_the_partition() {
        let mut s = store(1024);
        s.fill(3, b"a", Some(("1".into(), v(1))), 5, s.mark(3), MS);
        s.fill(4, b"b", Some(("2".into(), v(1))), 5, s.mark(4), MS);
        s.on_epoch(3, 6);
        assert_eq!(s.get(b"a", MS), None);
        assert!(s.get(b"b", MS).is_some());
        // A read from the old epoch is not kept once a newer one was seen.
        s.fill(3, b"a", Some(("x".into(), v(2))), 7, s.mark(3), MS);
        s.fill(3, b"c", Some(("y".into(), v(2))), 6, s.mark(3), MS);
        assert!(s.get(b"a", MS).is_some());
        assert_eq!(s.get(b"c", MS), None);
    }

    #[test]
    fn the_lru_keeps_it_within_max_bytes() {
        let mut s = store(10);
        for (i, key) in [b"k1", b"k2", b"k3"].iter().enumerate() {
            s.fill(0, *key, Some(("abc".into(), v(i as u64))), 1, s.mark(0), MS);
        }
        assert!(s.bytes() <= 10);
        assert_eq!(s.get(b"k1", MS), None);
        assert!(s.get(b"k3", MS).is_some());
    }
}
