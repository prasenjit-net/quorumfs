//! Placement and failover planning: given the table and which nodes are alive, the changes
//! the control leader proposes. Pure, so it is tested on its own.

use std::collections::{BTreeMap, BTreeSet};

use quorumfs_membership::ProcessId;

use crate::state::{CacheTable, TableOp};

/// A node that may take new copies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Candidate {
    pub(crate) process: ProcessId,
    /// Its value of the cache's `spread_by` tag.
    pub(crate) zone: Option<String>,
}

#[derive(Default)]
struct Load {
    copies: usize,
    primaries: usize,
    reserved: u64,
}

struct Planner<'a> {
    table: &'a CacheTable,
    candidates: &'a [Candidate],
    dead: &'a BTreeSet<ProcessId>,
    loads: BTreeMap<ProcessId, Load>,
}

impl<'a> Planner<'a> {
    fn new(
        table: &'a CacheTable,
        candidates: &'a [Candidate],
        dead: &'a BTreeSet<ProcessId>,
    ) -> Self {
        let mut loads: BTreeMap<ProcessId, Load> = BTreeMap::new();
        for info in &table.table {
            for (pos, p) in info.copies.iter().enumerate() {
                let load = loads.entry(*p).or_default();
                load.copies += 1;
                load.primaries += usize::from(pos == 0);
                load.reserved += table.position_bytes(pos);
            }
        }
        Self {
            table,
            candidates,
            dead,
            loads,
        }
    }

    fn account(&mut self, copies: &[ProcessId], sign: bool) {
        for (pos, p) in copies.iter().enumerate() {
            let bytes = self.table.position_bytes(pos);
            let load = self.loads.entry(*p).or_default();
            if sign {
                load.copies += 1;
                load.primaries += usize::from(pos == 0);
                load.reserved += bytes;
            } else {
                load.copies -= 1;
                load.primaries -= usize::from(pos == 0);
                load.reserved -= bytes;
            }
        }
    }

    fn zone(&self, p: &ProcessId) -> Option<&str> {
        self.candidates
            .iter()
            .find(|c| c.process == *p)
            .and_then(|c| c.zone.as_deref())
    }

    /// The best node for `position` of partition `partition`, given the copies chosen so
    /// far: one with room in its budget, in a zone none of them uses if possible, then the
    /// least loaded.
    fn pick(&self, partition: u32, position: usize, chosen: &[ProcessId]) -> Option<ProcessId> {
        let need = self.table.position_bytes(position);
        let zones: BTreeSet<Option<&str>> = chosen.iter().map(|p| self.zone(p)).collect();
        let n = self.candidates.len();
        self.candidates
            .iter()
            .enumerate()
            .filter(|(_, c)| !chosen.contains(&c.process) && !self.dead.contains(&c.process))
            .filter(|(_, c)| {
                let budget = self.table.budgets.get(&c.process).copied().unwrap_or(0);
                let reserved = self.loads.get(&c.process).map_or(0, |l| l.reserved);
                reserved + need <= budget
            })
            .min_by_key(|(i, c)| {
                let load = self.loads.get(&c.process);
                let shared_zone = c.zone.is_some() && zones.contains(&c.zone.as_deref());
                (
                    shared_zone,
                    if position == 0 {
                        load.map_or(0, |l| l.primaries)
                    } else {
                        0
                    },
                    load.map_or(0, |l| l.copies),
                    // Rotate ties, so equal nodes take turns.
                    (i + n - (partition as usize % n.max(1))) % n.max(1),
                )
            })
            .map(|(_, c)| c.process)
    }

    fn fill(&self, partition: u32, copies: &mut Vec<ProcessId>, target: usize) {
        while copies.len() < target {
            match self.pick(partition, copies.len(), copies) {
                Some(p) => copies.push(p),
                None => break,
            }
        }
    }
}

/// The table changes that repair and complete placement: assign unassigned partitions,
/// promote an in-sync backup when a primary is `dead`, drop dead copies, and add copies
/// up to the most replicas any cache uses.
pub(crate) fn plan(
    table: &CacheTable,
    candidates: &[Candidate],
    dead: &BTreeSet<ProcessId>,
) -> Vec<TableOp> {
    let target = table.target_copies();
    if target == 0 || table.partitions == 0 {
        return Vec::new();
    }
    let mut planner = Planner::new(table, candidates, dead);
    let mut ops = Vec::new();
    for (index, info) in table.table.iter().enumerate() {
        let partition = index as u32;
        let alive: Vec<ProcessId> = info
            .copies
            .iter()
            .filter(|p| !dead.contains(p))
            .copied()
            .collect();
        let (mut copies, reset) = match info.primary() {
            None => (Vec::new(), true),
            Some(primary) if dead.contains(&primary) => {
                // Promote the first surviving in-sync backup that holds every cache.
                let promoted = alive.iter().copied().find(|p| {
                    info.is_in_sync(p) && info.position(p).is_some_and(|old| table.covers(old, 0))
                });
                match promoted {
                    Some(p) => {
                        let mut copies = vec![p];
                        copies.extend(alive.iter().filter(|q| **q != p));
                        (copies, false)
                    }
                    // No in-sync copy left: start over, empty, on the best node.
                    None => {
                        planner.account(&info.copies, false);
                        let fresh = planner.pick(partition, 0, &[]);
                        planner.account(&info.copies, true);
                        match fresh {
                            Some(p) => {
                                let mut copies = vec![p];
                                copies.extend(alive.iter().filter(|q| **q != p));
                                (copies, true)
                            }
                            None => continue,
                        }
                    }
                }
            }
            Some(_) => (alive, false),
        };
        copies.truncate(target);
        planner.account(&info.copies, false);
        planner.fill(partition, &mut copies, target);
        planner.account(&copies, true);
        if copies.is_empty() {
            continue;
        }
        if copies != info.copies {
            ops.push(TableOp::Assign {
                partition,
                expected: info.epoch,
                copies,
                reset,
            });
        }
    }
    ops
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use super::*;
    use crate::config::CacheSpec;
    use crate::state::{CacheRecord, PartitionInfo};

    fn process(i: u8) -> ProcessId {
        ProcessId {
            addr: SocketAddr::from(([10, 0, 0, i], 7946)),
            incarnation: 1,
        }
    }

    fn table(nodes: u8, partitions: u32, replicas: u8) -> (CacheTable, Vec<Candidate>) {
        let mut t = CacheTable {
            partitions,
            table: vec![PartitionInfo::default(); partitions as usize],
            ..CacheTable::default()
        };
        let mut spec = CacheSpec::new(u64::from(partitions) * 100);
        spec.replicas = replicas;
        t.caches.insert("c".into(), CacheRecord { id: 1, spec });
        let candidates = (0..nodes)
            .map(|i| {
                t.budgets.insert(process(i), 1 << 30);
                Candidate {
                    process: process(i),
                    zone: Some(format!("zone-{}", i % 3)),
                }
            })
            .collect();
        (t, candidates)
    }

    /// Apply `ops` the way `CacheState` would, minus the checks.
    fn apply(t: &mut CacheTable, ops: Vec<TableOp>) {
        for op in ops {
            if let TableOp::Assign {
                partition, copies, ..
            } = op
            {
                let info = &mut t.table[partition as usize];
                info.epoch += 1;
                info.in_sync = copies.clone();
                info.copies = copies;
            }
        }
    }

    #[test]
    fn placement_is_even_and_spread_across_zones() {
        let (mut t, candidates) = table(5, 256, 2);
        let ops = plan(&t, &candidates, &BTreeSet::new());
        assert_eq!(ops.len(), 256);
        apply(&mut t, ops);
        let mut copies: BTreeMap<ProcessId, usize> = BTreeMap::new();
        let mut primaries: BTreeMap<ProcessId, usize> = BTreeMap::new();
        for info in &t.table {
            assert_eq!(info.copies.len(), 2);
            let zones: BTreeSet<_> = info
                .copies
                .iter()
                .map(|p| {
                    candidates
                        .iter()
                        .find(|c| c.process == *p)
                        .unwrap()
                        .zone
                        .clone()
                })
                .collect();
            assert_eq!(zones.len(), 2, "copies share a zone: {info:?}");
            *primaries.entry(info.copies[0]).or_default() += 1;
            for p in &info.copies {
                *copies.entry(*p).or_default() += 1;
            }
        }
        let spread =
            |m: &BTreeMap<ProcessId, usize>| m.values().max().unwrap() - m.values().min().unwrap();
        assert!(spread(&primaries) <= 1, "{primaries:?}");
        assert!(spread(&copies) <= 1, "{copies:?}");
        // A settled table needs no changes.
        assert!(plan(&t, &candidates, &BTreeSet::new()).is_empty());
    }

    #[test]
    fn a_dead_primary_is_replaced_by_its_in_sync_backup() {
        let (mut t, candidates) = table(4, 8, 2);
        let ops = plan(&t, &candidates, &BTreeSet::new());
        apply(&mut t, ops);
        let victim = t.table[0].copies[0];
        let backup = t.table[0].copies[1];
        let dead = BTreeSet::from([victim]);
        let alive: Vec<Candidate> = candidates
            .iter()
            .filter(|c| c.process != victim)
            .cloned()
            .collect();
        let ops = plan(&t, &alive, &dead);
        let op = ops.iter().find(|op| op.partition() == 0).unwrap();
        let TableOp::Assign { copies, reset, .. } = op else {
            panic!("{op:?}")
        };
        assert_eq!(copies[0], backup);
        assert!(!reset);
        assert_eq!(copies.len(), 2);
        assert!(!copies.contains(&victim));
        // Every partition the victim held changes; no other.
        let touched: BTreeSet<u32> = ops.iter().map(TableOp::partition).collect();
        let held: BTreeSet<u32> = (0..8)
            .filter(|p| t.table[*p as usize].copies.contains(&victim))
            .collect();
        assert_eq!(touched, held);
    }

    #[test]
    fn with_no_in_sync_copy_left_the_partition_starts_over() {
        let (mut t, candidates) = table(4, 4, 2);
        let ops = plan(&t, &candidates, &BTreeSet::new());
        apply(&mut t, ops);
        let info = &mut t.table[0];
        let (victim, stale) = (info.copies[0], info.copies[1]);
        info.in_sync = vec![victim];
        let ops = plan(&t, &candidates, &BTreeSet::from([victim]));
        let op = ops.iter().find(|op| op.partition() == 0).unwrap();
        let TableOp::Assign { copies, reset, .. } = op else {
            panic!("{op:?}")
        };
        assert!(reset);
        assert!(copies.contains(&stale) && !copies.contains(&victim));
    }

    #[test]
    fn no_node_is_given_more_than_its_budget() {
        let (mut t, candidates) = table(3, 16, 1);
        // Each copy needs 100 bytes; node 0 can take only 2.
        t.budgets.insert(process(0), 200);
        let ops = plan(&t, &candidates, &BTreeSet::new());
        apply(&mut t, ops);
        assert!(t.reserved(&process(0)) <= 200);
        assert!(t.table.iter().all(|p| p.copies.len() == 1));
    }
}
