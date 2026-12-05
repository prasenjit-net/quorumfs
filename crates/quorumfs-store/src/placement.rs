//! Where a new namespace's replicas go, and where a replacement replica goes: nodes with
//! room, one per zone first, least reserved first. Planned by the control leader and checked again in apply, so placements
//! planned at once never overcommit a node.

use std::collections::BTreeSet;

use quorumfs_membership::ProcessId;

use quorumfs_raft::RaftNodeId;

use crate::config::NamespaceSpec;
use crate::state::{NamespaceRecord, StoreTable};

/// A node that could take a replica.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    /// The node.
    pub process: ProcessId,
    /// Its value of the namespace's `spread_by` tag, if it has one.
    pub zone: Option<String>,
    /// Whether it takes replicas: live, holding a node lease, and its tags known.
    pub accepts: bool,
}

/// `spec.replicas` distinct nodes for a new namespace, or `None` if too few have room.
pub fn place(
    table: &StoreTable,
    spec: &NamespaceSpec,
    candidates: &[Candidate],
) -> Option<Vec<ProcessId>> {
    let mut fit: Vec<&Candidate> = candidates
        .iter()
        .filter(|c| c.accepts && table.fits(&c.process, spec))
        .collect();
    fit.sort_by_key(|c| (table.reserved(&c.process), c.process));
    let wanted = usize::from(spec.replicas);
    let mut chosen: Vec<ProcessId> = Vec::with_capacity(wanted);
    if spec.spread_by.is_some() {
        let mut zones = BTreeSet::new();
        for c in &fit {
            if chosen.len() < wanted && zones.insert(c.zone.as_deref()) {
                chosen.push(c.process);
            }
        }
    }
    for c in &fit {
        if chosen.len() < wanted && !chosen.contains(&c.process) {
            chosen.push(c.process);
        }
    }
    (chosen.len() == wanted).then_some(chosen)
}

/// A node for a new replica of `record` in place of voter `remove` (or in addition, if
/// `None`): one with room that holds no replica of it yet, in a zone the remaining voters
/// don't cover when possible, least reserved first. `None` if no node can take it.
pub fn replacement(
    table: &StoreTable,
    record: &NamespaceRecord,
    remove: Option<RaftNodeId>,
    candidates: &[Candidate],
) -> Option<ProcessId> {
    let zone_of = |p: &ProcessId| {
        candidates
            .iter()
            .find(|c| c.process == *p)
            .and_then(|c| c.zone.clone())
    };
    let covered: BTreeSet<Option<String>> = record
        .voters
        .iter()
        .filter(|(id, _)| Some(**id) != remove)
        .map(|(_, p)| zone_of(p))
        .collect();
    candidates
        .iter()
        .filter(|c| {
            c.accepts && !record.reserves_on(&c.process) && table.fits(&c.process, &record.spec)
        })
        .min_by_key(|c| {
            let spreads = record.spec.spread_by.is_none() || !covered.contains(&c.zone);
            (!spreads, table.reserved(&c.process), c.process)
        })
        .map(|c| c.process)
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use super::*;
    use crate::config::NamespaceKind;

    fn process(i: u8) -> ProcessId {
        ProcessId {
            addr: SocketAddr::from(([10, 0, 0, i], 7946)),
            incarnation: 1,
        }
    }

    fn candidates(n: u8) -> Vec<Candidate> {
        (1..=n)
            .map(|i| Candidate {
                process: process(i),
                zone: Some(format!("zone-{}", i % 3)),
                accepts: true,
            })
            .collect()
    }

    fn table(n: u8, budget: u64) -> StoreTable {
        StoreTable {
            budgets: (1..=n).map(|i| (process(i), budget)).collect(),
            ..StoreTable::default()
        }
    }

    #[test]
    fn replicas_spread_across_zones_on_the_least_loaded_nodes() {
        let spec = NamespaceSpec::new(NamespaceKind::Kv, 1 << 20);
        let table = table(6, 1 << 30);
        let all = candidates(6);
        let placed = place(&table, &spec, &all).unwrap();
        let zones: BTreeSet<_> = placed
            .iter()
            .map(|p| all.iter().find(|c| c.process == *p).unwrap().zone.clone())
            .collect();
        assert_eq!(placed.len(), 3);
        assert_eq!(zones.len(), 3, "{placed:?}");

        // Without spreading, still distinct nodes.
        let spec = NamespaceSpec {
            spread_by: None,
            ..spec
        };
        let placed = place(&table, &spec, &candidates(6)).unwrap();
        assert_eq!(placed.iter().collect::<BTreeSet<_>>().len(), 3);
    }

    #[test]
    fn too_few_nodes_with_room_place_nothing() {
        let spec = NamespaceSpec::new(NamespaceKind::Kv, 1 << 20);
        // 1 MiB + 16 MiB log + 1 MiB headroom doesn't fit in 16 MiB.
        assert_eq!(place(&table(5, 16 << 20), &spec, &candidates(5)), None);
        let mut few = candidates(5);
        for c in &mut few[2..] {
            c.accepts = false;
        }
        assert_eq!(place(&table(5, 1 << 30), &spec, &few), None);
    }

    #[test]
    fn a_replacement_goes_to_an_uncovered_zone_on_a_node_without_a_replica() {
        let spec = NamespaceSpec::new(NamespaceKind::Kv, 1 << 20);
        let all = candidates(6);
        let mut table = table(6, 1 << 30);
        // Replicas on 1, 2, 3: zones 1, 2, 0.
        let record = NamespaceRecord {
            id: 7,
            kind: NamespaceKind::Kv,
            spec: spec.clone(),
            epoch: 1,
            voters: (1..=3u8).map(|i| (u64::from(i), process(i))).collect(),
            change: None,
            fresh: false,
            seed: None,
            version: 1,
        };
        table.namespaces.insert("ns".into(), record.clone());
        // Replacing the replica on 2 (zone 2): node 5 is the only other node in zone 2.
        assert_eq!(
            replacement(&table, &record, Some(2), &all),
            Some(process(5))
        );
        // Not if it can't take replicas: then any node without one.
        let mut fewer = all.clone();
        fewer[4].accepts = false;
        let other = replacement(&table, &record, Some(2), &fewer).unwrap();
        assert!([4, 6].map(process).contains(&other), "{other:?}");
        // No node left without a replica.
        let three: Vec<Candidate> = all[..3].to_vec();
        assert_eq!(replacement(&table, &record, Some(2), &three), None);
    }
}
