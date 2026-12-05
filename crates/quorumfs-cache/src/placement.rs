//! Placement, failover and rebalancing plans: given the table and which nodes are alive,
//! the changes the control leader proposes. Pure, so it is tested on its own.

use std::collections::{BTreeMap, BTreeSet};

use quorumfs_membership::ProcessId;

use crate::state::{CacheTable, PartitionInfo, TableOp};

/// A live node with a budget.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Candidate {
    pub(crate) process: ProcessId,
    /// Its value of the cache's `spread_by` tag.
    pub(crate) zone: Option<String>,
    /// Whether it takes new copies: not while draining.
    pub(crate) accepts: bool,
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
        let mut planner = Self {
            table,
            candidates,
            dead,
            loads: BTreeMap::new(),
        };
        for info in &table.table {
            planner.account_info(info, true);
        }
        planner
    }

    /// Count (or uncount) every copy of `info`, the joining one included.
    fn account_info(&mut self, info: &PartitionInfo, sign: bool) {
        self.account(&info.copies, sign);
        if let Some(j) = info.joining
            && let Some(slot) = info.slot(&j.process)
        {
            self.account_one(j.process, slot, sign);
        }
    }

    fn account(&mut self, copies: &[ProcessId], sign: bool) {
        for (pos, p) in copies.iter().enumerate() {
            self.account_one(*p, pos, sign);
        }
    }

    fn account_one(&mut self, p: ProcessId, pos: usize, sign: bool) {
        let bytes = self.table.position_bytes(pos);
        let load = self.loads.entry(p).or_default();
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

    /// Whether `p` has room for a copy at `position`, near caches included.
    fn fits(&self, p: &ProcessId, position: usize) -> bool {
        let budget = self.table.budgets.get(p).copied().unwrap_or(0);
        let reserved = self.loads.get(p).map_or(0, |l| l.reserved);
        reserved + self.table.near_bytes() + self.table.position_bytes(position) <= budget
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
        let zones: BTreeSet<Option<&str>> = chosen.iter().map(|p| self.zone(p)).collect();
        let n = self.candidates.len();
        self.candidates
            .iter()
            .enumerate()
            .filter(|(_, c)| {
                c.accepts && !chosen.contains(&c.process) && !self.dead.contains(&c.process)
            })
            .filter(|(_, c)| self.fits(&c.process, position))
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
        // A move whose new node died, or no longer takes copies, is called off.
        let drop_join = info.joining.is_some_and(|j| {
            dead.contains(&j.process)
                || !candidates
                    .iter()
                    .any(|c| c.process == j.process && c.accepts)
        });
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
                        planner.account_info(info, false);
                        let fresh = planner.pick(partition, 0, &[]);
                        planner.account_info(info, true);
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
        planner.account_info(info, false);
        planner.fill(partition, &mut copies, target);
        planner.account(&copies, true);
        if copies.is_empty() {
            continue;
        }
        if copies != info.copies || drop_join || reset {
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

/// Moves that even out placement, and empty draining nodes: up to `max_moves` partitions
/// with a joining copy at once. Run once [`plan`] has nothing left to repair.
///
/// A move only starts on a partition that is fully in sync and has all its copies. It
/// never puts two copies in one zone where the copy it replaces didn't, and never goes over
/// a node's budget. Each move adds a joining copy; the partition's primary finishes it.
pub(crate) fn rebalance(
    table: &CacheTable,
    candidates: &[Candidate],
    max_moves: usize,
) -> Vec<TableOp> {
    let target = table.target_copies();
    if target == 0 || table.partitions == 0 || candidates.is_empty() {
        return Vec::new();
    }
    let in_flight = table.table.iter().filter(|p| p.joining.is_some()).count();
    let mut planner = Planner::new(table, candidates, &EMPTY);
    // Count each move as done: the joining copy in place of the one it replaces.
    for info in &table.table {
        if let Some(j) = info.joining
            && let Some(slot) = info.position(&j.replaces)
        {
            planner.account_one(j.replaces, slot, false);
        }
    }
    let mut busy: BTreeSet<usize> = table
        .table
        .iter()
        .enumerate()
        .filter(|(_, p)| {
            p.joining.is_some() || p.copies.len() < target || p.in_sync.len() < p.copies.len()
        })
        .map(|(i, _)| i)
        .collect();
    let mut ops = Vec::new();
    for _ in in_flight..max_moves {
        let Some((index, from, to)) = next_move(&planner, &busy) else {
            break;
        };
        let info = &table.table[index];
        let slot = info.position(&from).expect("from holds a copy");
        planner.account_one(from, slot, false);
        planner.account_one(to, slot, true);
        busy.insert(index);
        ops.push(TableOp::Join {
            partition: index as u32,
            expected: info.epoch,
            process: to,
            replaces: from,
        });
    }
    ops
}

static EMPTY: BTreeSet<ProcessId> = BTreeSet::new();

/// The next move: a copy off a draining node, else a copy sharing a zone with another of
/// its partition when a node in a free zone can take it, else a copy off the most loaded
/// node onto one with at least two copies fewer.
fn next_move(
    planner: &Planner<'_>,
    busy: &BTreeSet<usize>,
) -> Option<(usize, ProcessId, ProcessId)> {
    let table = planner.table;
    let copies = |p: &ProcessId| planner.loads.get(p).map_or(0, |l| l.copies);
    let primaries = |p: &ProcessId| planner.loads.get(p).map_or(0, |l| l.primaries);
    let mut sources: Vec<(bool, ProcessId)> = table
        .draining
        .iter()
        .filter(|p| copies(p) > 0)
        .map(|p| (true, *p))
        .collect();
    let accepting = || {
        planner
            .candidates
            .iter()
            .filter(|c| c.accepts)
            .map(|c| c.process)
    };
    let mut loaded: Vec<ProcessId> = accepting().collect();
    loaded.sort_by_key(|p| std::cmp::Reverse((copies(p), primaries(p))));
    sources.extend(loaded.into_iter().map(|p| (false, p)));
    let mut targets: Vec<ProcessId> = accepting().collect();
    targets.sort_by_key(|p| (copies(p), primaries(p)));
    // Copies sharing a zone, while a node in a zone the partition lacks can take one.
    for (index, info) in table.table.iter().enumerate() {
        if busy.contains(&index) {
            continue;
        }
        let zones: Vec<Option<&str>> = info.copies.iter().map(|p| planner.zone(p)).collect();
        // The last copy whose zone an earlier copy has: a backup, never the primary.
        let Some(slot) = (1..zones.len())
            .rev()
            .find(|&i| zones[i].is_some() && zones[..i].contains(&zones[i]))
        else {
            continue;
        };
        let from = info.copies[slot];
        let to = targets.iter().find(|t| {
            info.position(t).is_none()
                && planner.zone(t).is_some_and(|z| !zones.contains(&Some(z)))
                && planner.fits(t, slot)
        });
        if let Some(to) = to {
            return Some((index, from, *to));
        }
    }
    for (draining, from) in sources {
        for to in &targets {
            if *to == from || (!draining && copies(&from) < copies(to) + 2) {
                continue;
            }
            // Move primaries while that evens them out too, else backups.
            let want_primary = draining || primaries(&from) > primaries(to) + 1;
            // The first partition of the wanted kind, else the first of any.
            let mut fallback = None;
            let mut best = None;
            for (index, info) in table.table.iter().enumerate() {
                if busy.contains(&index) || info.position(to).is_some() {
                    continue;
                }
                let Some(slot) = info.position(&from) else {
                    continue;
                };
                if !planner.fits(to, slot) || !zone_ok(planner, info, from, *to) {
                    continue;
                }
                if (slot == 0) == want_primary {
                    best = Some(index);
                    break;
                }
                fallback = fallback.or(Some(index));
            }
            if let Some(index) = best.or(fallback) {
                return Some((index, from, *to));
            }
        }
    }
    None
}

/// Whether `to` replacing `from` in `info` shares a zone with another copy only where
/// `from` did.
fn zone_ok(planner: &Planner<'_>, info: &PartitionInfo, from: ProcessId, to: ProcessId) -> bool {
    let Some(zone) = planner.zone(&to) else {
        return true;
    };
    let others: BTreeSet<&str> = info
        .copies
        .iter()
        .filter(|p| **p != from)
        .filter_map(|p| planner.zone(p))
        .collect();
    !others.contains(zone) || planner.zone(&from).is_some_and(|z| others.contains(z))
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
                    accepts: true,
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

    /// Run `rebalance` to the end, finishing each move as a primary would.
    fn rebalance_fully(t: &mut CacheTable, candidates: &[Candidate]) -> usize {
        let mut moves = 0;
        for _ in 0..1000 {
            let ops = rebalance(t, candidates, 16);
            if ops.is_empty() {
                return moves;
            }
            for op in ops {
                let TableOp::Join {
                    partition,
                    process,
                    replaces,
                    ..
                } = op
                else {
                    panic!("{op:?}")
                };
                let info = &mut t.table[partition as usize];
                assert!(info.joining.is_none());
                for p in info.copies.iter_mut().chain(info.in_sync.iter_mut()) {
                    if *p == replaces {
                        *p = process;
                    }
                }
                info.epoch += 1;
                moves += 1;
            }
        }
        panic!("rebalancing never ends");
    }

    fn counts(t: &CacheTable) -> (BTreeMap<ProcessId, usize>, BTreeMap<ProcessId, usize>) {
        let mut copies: BTreeMap<ProcessId, usize> = BTreeMap::new();
        let mut primaries: BTreeMap<ProcessId, usize> = BTreeMap::new();
        for info in &t.table {
            *primaries.entry(info.copies[0]).or_default() += 1;
            for p in &info.copies {
                *copies.entry(*p).or_default() += 1;
            }
        }
        (copies, primaries)
    }

    fn zones_distinct(t: &CacheTable, candidates: &[Candidate]) -> bool {
        t.table.iter().all(|info| {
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
            zones.len() == info.copies.len()
        })
    }

    #[test]
    fn a_new_node_gets_its_share_of_copies_and_primaries() {
        let (mut t, mut candidates) = table(5, 256, 2);
        let fifth = candidates.pop().unwrap();
        let ops = plan(&t, &candidates, &BTreeSet::new());
        apply(&mut t, ops);
        candidates.push(fifth.clone());
        let moves = rebalance_fully(&mut t, &candidates);
        let (copies, primaries) = counts(&t);
        let spread =
            |m: &BTreeMap<ProcessId, usize>| m.values().max().unwrap() - m.values().min().unwrap();
        assert_eq!(copies.len(), 5);
        assert!(spread(&copies) <= 1, "{copies:?}");
        assert!(spread(&primaries) <= 2, "{primaries:?}");
        // Near the fewest moves, the new node's share: keeping zones apart costs some
        // indirect ones.
        let share = copies[&fifth.process];
        assert!(moves <= share + share / 2, "{moves} moves for {share}");
        assert!(zones_distinct(&t, &candidates));
        assert!(plan(&t, &candidates, &BTreeSet::new()).is_empty());
    }

    #[test]
    fn a_draining_node_loses_every_copy() {
        let (mut t, mut candidates) = table(6, 64, 2);
        let ops = plan(&t, &candidates, &BTreeSet::new());
        apply(&mut t, ops);
        let leaving = candidates[1].process;
        t.draining.insert(leaving);
        candidates[1].accepts = false;
        rebalance_fully(&mut t, &candidates);
        assert!(t.table.iter().all(|p| p.slot(&leaving).is_none()));
        let (copies, _) = counts(&t);
        assert_eq!(copies.len(), 5);
        assert!(copies.values().max().unwrap() - copies.values().min().unwrap() <= 1);
        assert!(zones_distinct(&t, &candidates));
    }

    #[test]
    fn moves_wait_for_partitions_to_settle() {
        let (mut t, candidates) = table(3, 8, 2);
        let ops = plan(&t, &candidates, &BTreeSet::new());
        apply(&mut t, ops);
        // A busy table: every partition mid-move or catching up.
        for (i, info) in t.table.iter_mut().enumerate() {
            if i % 2 == 0 {
                info.in_sync.truncate(1);
            } else {
                info.joining = Some(crate::state::Joining {
                    process: process(9),
                    replaces: info.copies[1],
                });
            }
        }
        t.draining.insert(t.table[0].copies[0]);
        assert!(rebalance(&t, &candidates, 16).is_empty());
    }

    #[test]
    fn copies_sharing_a_zone_move_apart() {
        let (mut t, candidates) = table(4, 16, 2);
        let ops = plan(&t, &candidates, &BTreeSet::new());
        apply(&mut t, ops);
        // Nodes 0 and 3 share zone 0: put both copies of partition 5 there.
        t.table[5].copies = vec![process(0), process(3)];
        t.table[5].in_sync = t.table[5].copies.clone();
        rebalance_fully(&mut t, &candidates);
        assert!(zones_distinct(&t, &candidates));
        assert_eq!(t.table[5].copies[0], process(0), "the primary stays");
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
