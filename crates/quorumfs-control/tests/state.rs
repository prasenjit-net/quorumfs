//! `ControlState` on its own: entries, ids, extensions and snapshots.

use std::collections::BTreeSet;
use std::net::SocketAddr;

use quorumfs_control::{
    ApplyContext, ControlEntry, ControlExtension, ControlReply, ControlState, ExtId, Rejection,
    bootstrap_id,
};
use quorumfs_membership::{Extension, ProcessId, Profile};
use quorumfs_raft::{ApplyError, StateMachine};

fn process(host: u8, incarnation: u64) -> ProcessId {
    ProcessId {
        addr: SocketAddr::from(([10, 0, 0, host], 7946)),
        incarnation,
    }
}

fn init(profile: Profile) -> ControlEntry {
    ControlEntry::Init {
        cluster_id: "c".into(),
        profile: profile.bits(),
        cluster_epoch: 1,
        bootstrap: process(1, 100),
    }
}

/// Apply entries from log index 1 on; return the replies.
fn apply(state: &mut ControlState, from: u64, entries: &[ControlEntry]) -> Vec<ControlReply> {
    entries
        .iter()
        .zip(from..)
        .map(|(e, index)| ControlReply::decode(&state.apply(index, &e.encode()).unwrap()).unwrap())
        .collect()
}

fn core() -> ControlState {
    ControlState::new(Profile::CORE, Vec::new()).unwrap()
}

#[test]
fn ids_are_unique_per_process_and_never_reused() {
    let mut s = core();
    let alloc = |host, inc| ControlEntry::AllocateId {
        process: process(host, inc),
    };
    // Before Init, nothing but Init applies.
    assert_eq!(
        apply(&mut s, 1, &[alloc(2, 1)]),
        [ControlReply::Rejected(Rejection::NotInitialized)]
    );

    let replies = apply(
        &mut s,
        2,
        &[
            init(Profile::CORE),
            alloc(2, 1),
            alloc(3, 1),
            alloc(2, 1), // Asked again: the same id.
            alloc(2, 5), // Restarted: a new id, and the old process's goes.
            alloc(2, 1), // The old process is gone for good.
            init(Profile::CORE),
        ],
    );
    let base = 1u64 << 48;
    assert_eq!(
        replies,
        [
            ControlReply::Done,
            ControlReply::Id(base | 3),
            ControlReply::Id(base | 4),
            ControlReply::Id(base | 3),
            ControlReply::Id(base | 6),
            ControlReply::Rejected(Rejection::Superseded),
            ControlReply::Rejected(Rejection::AlreadyInitialized),
        ]
    );
    assert_eq!(s.raft_id(&process(1, 100)), Some(bootstrap_id(1)));
    assert_eq!(s.raft_id(&process(2, 1)), None);
    assert_eq!(s.process_of(base | 6), Some(process(2, 5)));
    let ids: BTreeSet<u64> = s.core().ids.values().copied().collect();
    assert_eq!(ids.len(), s.core().ids.len(), "ids are unique");

    // Evicted processes lose their id and get no new one.
    let replies = apply(
        &mut s,
        9,
        &[
            ControlEntry::Evict {
                process: process(3, 1),
            },
            alloc(3, 1),
            ControlEntry::SetProto { version: 2 },
            ControlEntry::SetProto { version: 2 },
        ],
    );
    assert_eq!(
        replies,
        [
            ControlReply::Done,
            ControlReply::Rejected(Rejection::Evicted),
            ControlReply::Done,
            ControlReply::Rejected(Rejection::StaleProto),
        ]
    );
    assert_eq!(s.core().active_proto, 2);
}

#[test]
fn init_with_another_profile_is_fatal() {
    let mut s = core();
    let entry = init(Profile::CORE.with(Extension::Kv));
    assert!(s.apply(1, &entry.encode()).is_err());
}

#[test]
fn core_entries_have_a_fixed_encoding() {
    // Golden bytes: changing any of these breaks every existing log. Add variants instead.
    let p = process(2, 7);
    let cases: [(ControlEntry, &[u8]); 8] = [
        (
            init(Profile::CORE),
            &[0, 1, b'c', 0, 1, 0, 10, 0, 0, 1, 0x8a, 0x3e, 100],
        ),
        (
            ControlEntry::AllocateId { process: p },
            &[1, 0, 10, 0, 0, 2, 0x8a, 0x3e, 7],
        ),
        (
            ControlEntry::Evict { process: p },
            &[2, 0, 10, 0, 0, 2, 0x8a, 0x3e, 7],
        ),
        (ControlEntry::SetProto { version: 3 }, &[3, 3]),
        (
            ControlEntry::Ext {
                id: ExtId(9),
                payload: vec![0xaa, 0xbb],
            },
            &[4, 9, 2, 0xaa, 0xbb],
        ),
        (
            ControlEntry::GrantLease {
                name: "j".into(),
                holder: p,
                ttl_ms: 100,
                expected: None,
            },
            &[5, 1, b'j', 0, 10, 0, 0, 2, 0x8a, 0x3e, 7, 100, 0],
        ),
        (
            ControlEntry::GrantLease {
                name: "j".into(),
                holder: p,
                ttl_ms: 100,
                expected: Some(5),
            },
            &[5, 1, b'j', 0, 10, 0, 0, 2, 0x8a, 0x3e, 7, 100, 1, 5],
        ),
        (
            ControlEntry::ReleaseLease {
                name: "j".into(),
                token: 5,
            },
            &[6, 1, b'j', 5],
        ),
    ];
    for (entry, bytes) in cases {
        assert_eq!(entry.encode(), bytes, "{entry:?}");
        assert_eq!(ControlEntry::decode(bytes).unwrap(), entry);
    }
}

#[test]
fn lease_grants_are_compare_and_set_with_rising_tokens() {
    let mut s = core();
    let grant = |host, expected| ControlEntry::GrantLease {
        name: "job".into(),
        holder: process(host, 1),
        ttl_ms: 2000,
        expected,
    };
    let release = |token| ControlEntry::ReleaseLease {
        name: "job".into(),
        token,
    };
    let alloc = |host| ControlEntry::AllocateId {
        process: process(host, 1),
    };
    let base = 1u64 << 48;
    let replies = apply(
        &mut s,
        1,
        &[
            init(Profile::CORE),
            alloc(2),
            alloc(3),
            grant(9, None),            // 4: no Raft id
            grant(2, Some(base | 99)), // 5: it is free, not at that token
            grant(2, None),            // 6: granted
            grant(3, None),            // 7: no longer free
            grant(3, Some(base | 6)),  // 8: taken over
            release(base | 6),         // 9: an old token
            release(base | 8),         // 10: freed
            grant(2, None),            // 11: free again
        ],
    );
    assert_eq!(
        replies,
        [
            ControlReply::Done,
            ControlReply::Id(base | 2),
            ControlReply::Id(base | 3),
            ControlReply::Rejected(Rejection::UnknownProcess),
            ControlReply::Rejected(Rejection::LeaseChanged),
            ControlReply::Lease(base | 6),
            ControlReply::Rejected(Rejection::LeaseChanged),
            ControlReply::Lease(base | 8),
            ControlReply::Rejected(Rejection::LeaseChanged),
            ControlReply::Done,
            ControlReply::Lease(base | 11),
        ]
    );
    let record = s.lease("job").cloned().unwrap();
    assert_eq!(
        (record.holder, record.token, record.ttl_ms),
        (process(2, 1), base | 11, 2000)
    );

    // Leases survive a snapshot.
    let mut restored = core();
    restored.restore(&s.snapshot()).unwrap();
    assert_eq!(restored.lease("job"), Some(&record));
}

/// A test extension: a counter that adds the entry's byte. Its id and snapshot format vary.
#[derive(Default)]
struct Counter {
    id: u16,
    total: u64,
    applied: Vec<u64>,
}

impl ControlExtension for Counter {
    fn id(&self) -> ExtId {
        ExtId(self.id)
    }

    fn fresh(&self) -> Box<dyn ControlExtension> {
        Box::new(Counter {
            id: self.id,
            ..Default::default()
        })
    }

    fn recovered(&mut self, ctx: &ApplyContext) {
        // Marks the recovery in the state.
        self.applied.push(u64::MAX - ctx.unique_id());
    }

    fn apply(&mut self, ctx: &ApplyContext, payload: &[u8]) -> Result<Vec<u8>, ApplyError> {
        let [n] = payload else {
            return Err(ApplyError("one byte expected".into()));
        };
        self.total += u64::from(*n);
        self.applied.push(ctx.unique_id());
        Ok(self.total.to_le_bytes().to_vec())
    }

    /// One format per protocol version.
    fn snapshot_format(&self, proto: u16) -> u16 {
        self.id + 100 * proto
    }

    fn snapshot(&self, _proto: u16) -> Vec<u8> {
        postcard::to_stdvec(&(self.total, &self.applied)).unwrap()
    }

    fn restore(&mut self, format: u16, section: &[u8]) -> Result<(), ApplyError> {
        if format != self.snapshot_format(1) && format != self.snapshot_format(2) {
            return Err(ApplyError(format!("unknown format {format}")));
        }
        (self.total, self.applied) =
            postcard::from_bytes(section).map_err(|e| ApplyError(e.to_string()))?;
        Ok(())
    }
}

/// A control snapshot as raw parts: format, core section, `(ext id, format, bytes)`.
type RawSnapshot = (u16, Vec<u8>, Vec<(u16, u16, Vec<u8>)>);

fn with_counters() -> ControlState {
    let a = Counter {
        id: 7,
        ..Default::default()
    };
    let b = Counter {
        id: 8,
        ..Default::default()
    };
    ControlState::new(Profile::CORE, vec![Box::new(a), Box::new(b)]).unwrap()
}

fn ext(id: u16, n: u8) -> ControlEntry {
    ControlEntry::Ext {
        id: ExtId(id),
        payload: vec![n],
    }
}

fn total(reply: &ControlReply) -> u64 {
    let ControlReply::Ext(bytes) = reply else {
        panic!("not an extension reply: {reply:?}")
    };
    u64::from_le_bytes(bytes[..].try_into().unwrap())
}

#[test]
fn two_extensions_apply_and_snapshot_side_by_side() {
    let mut s = with_counters();
    let core_entries = [
        init(Profile::CORE),
        ControlEntry::AllocateId {
            process: process(2, 1),
        },
    ];
    apply(&mut s, 1, &core_entries);
    let replies = apply(&mut s, 3, &[ext(7, 5), ext(8, 1), ext(7, 2)]);
    assert_eq!(replies.iter().map(total).collect::<Vec<_>>(), [5, 1, 7]);
    let a = s.extension::<Counter>(ExtId(7)).unwrap();
    assert_eq!(a.applied, [(1 << 48) | 3, (1 << 48) | 5]);
    assert_eq!(s.extension::<Counter>(ExtId(8)).unwrap().total, 1);

    // Restore into a fresh replica: every section comes back.
    let snapshot = s.snapshot();
    let mut copy = with_counters();
    copy.restore(&snapshot).unwrap();
    assert_eq!(copy.core(), s.core());
    assert_eq!(
        copy.extension::<Counter>(ExtId(7)).unwrap().applied,
        a.applied
    );
    assert_eq!(copy.extension::<Counter>(ExtId(8)).unwrap().total, 1);

    // The core's entries and snapshot section encode the same with or without extensions.
    let mut plain = core();
    apply(&mut plain, 1, &core_entries);
    assert_eq!(plain.core(), s.core());
    let core_section = |snapshot: &[u8]| -> Vec<u8> {
        let (_format, core, _): RawSnapshot = postcard::from_bytes(snapshot).unwrap();
        core
    };
    assert_eq!(core_section(&plain.snapshot().0), core_section(&snapshot.0));

    // One extension's section is the same whether or not the other is registered.
    let mut alone = ControlState::new(
        Profile::CORE,
        vec![Box::new(Counter {
            id: 7,
            ..Default::default()
        })],
    )
    .unwrap();
    apply(&mut alone, 1, &core_entries);
    apply(&mut alone, 3, &[ext(7, 5)]);
    apply(&mut alone, 5, &[ext(7, 2)]);
    let section = |snapshot: &[u8], id: u16| -> (u16, Vec<u8>) {
        let (_, _, sections): RawSnapshot = postcard::from_bytes(snapshot).unwrap();
        sections
            .into_iter()
            .find(|s| s.0 == id)
            .map(|s| (s.1, s.2))
            .unwrap()
    };
    assert_eq!(section(&alone.snapshot().0, 7), section(&snapshot.0, 7));
    assert_eq!(section(&snapshot.0, 7).0, 107);
}

#[test]
fn an_entry_for_a_missing_extension_is_fatal() {
    let mut s = core();
    apply(&mut s, 1, &[init(Profile::CORE)]);
    assert!(s.apply(2, &ext(7, 1).encode()).is_err());

    // And a snapshot whose sections don't match the registry won't restore.
    let mut with = with_counters();
    apply(&mut with, 1, &[init(Profile::CORE)]);
    assert!(core().restore(&with.snapshot()).is_err());
    assert!(with_counters().restore(&s.snapshot()).is_err());
}

#[test]
fn extension_ids_must_be_distinct() {
    let twice: Vec<Box<dyn ControlExtension>> = vec![
        Box::new(Counter {
            id: 7,
            ..Default::default()
        }),
        Box::new(Counter {
            id: 7,
            ..Default::default()
        }),
    ];
    assert!(ControlState::new(Profile::CORE, twice).is_err());
}

/// The control snapshot's format follows the active protocol version, so every member
/// can read it; a node reads the current format and the previous one.
#[test]
fn snapshot_formats_follow_the_active_protocol() {
    let mut s = with_counters();
    apply(&mut s, 1, &[init(Profile::CORE), ext(7, 3)]);
    let raw = |s: &ControlState| -> RawSnapshot { postcard::from_bytes(&s.snapshot().0).unwrap() };
    let (format, _, sections) = raw(&s);
    assert_eq!(format, 1);
    assert_eq!(sections[0].1, 107);
    // Format 1 restores here, and so does format 2 once the protocol is raised.
    let v1 = s.snapshot();
    apply(&mut s, 3, &[ControlEntry::SetProto { version: 2 }]);
    let (format, _, sections) = raw(&s);
    assert_eq!(format, 2);
    assert_eq!(sections[0].1, 207);
    let mut copy = with_counters();
    copy.restore(&v1).unwrap();
    assert_eq!(copy.active_proto(), 1);
    copy.restore(&s.snapshot()).unwrap();
    assert_eq!(copy.core(), s.core());
    // An unknown format is refused.
    let (_, core, sections) = raw(&s);
    let bad: RawSnapshot = (3, core, sections);
    let bad = quorumfs_raft::Encoded(postcard::to_stdvec(&bad).unwrap().into());
    assert!(with_counters().restore(&bad).is_err());
}

/// A survivor's state, recovered: a new epoch, so ids and tokens from then on never
/// repeat one handed out before; the lost voters evicted; other processes get new ids
/// when they ask; extensions see the recovery.
#[test]
fn recovery_starts_a_new_epoch_that_reuses_no_id_or_token() {
    let mut s = with_counters();
    let alloc = |host| ControlEntry::AllocateId {
        process: process(host, 1),
    };
    let grant = |name: &str, host, expected| ControlEntry::GrantLease {
        name: name.into(),
        holder: process(host, 1),
        ttl_ms: 1000,
        expected,
    };
    let replies = apply(
        &mut s,
        1,
        &[
            init(Profile::CORE),
            ControlEntry::SetProto { version: 2 },
            alloc(2),
            alloc(3),
            alloc(4),
            grant("a", 2, None),
            ext(7, 1),
        ],
    );
    let ControlReply::Lease(old_token) = replies[5] else {
        panic!("{replies:?}");
    };
    let before: BTreeSet<u64> = s.core().ids.values().copied().collect();

    // Voter 1 survives; 3 and 4 are lost.
    let epoch = s
        .recover(process(1, 100), &[process(3, 1), process(4, 1)], 7)
        .unwrap();
    assert_eq!(epoch, 2);
    assert_eq!(s.cluster().unwrap().cluster_epoch, 2);
    assert_eq!(s.raft_id(&process(1, 100)), Some(bootstrap_id(2)));
    assert!(s.raft_id(&process(3, 1)).is_none());
    assert!(s.core().evicted.contains(&process(4, 1)));
    assert_eq!(s.core().recoveries.len(), 1);
    // The extension saw it, under the new epoch.
    let counter = s.extension::<Counter>(ExtId(7)).unwrap();
    assert_eq!(*counter.applied.last().unwrap(), u64::MAX - ((2 << 48) | 7));

    // It survives a snapshot (format 2), and the new group goes on from index 8.
    let mut copy = with_counters();
    copy.restore(&s.snapshot()).unwrap();
    assert_eq!(copy.core(), s.core());
    let replies = apply(
        &mut copy,
        8,
        &[
            alloc(2), // Its epoch-1 id is replaced.
            alloc(2), // Then kept.
            alloc(3), // Evicted.
            grant("a", 2, Some(old_token)),
        ],
    );
    let base = 2u64 << 48;
    assert_eq!(
        replies,
        [
            ControlReply::Id(base | 8),
            ControlReply::Id(base | 8),
            ControlReply::Rejected(Rejection::Evicted),
            ControlReply::Lease(base | 11),
        ]
    );
    assert!(base | 11 > old_token);
    for id in copy.core().ids.values() {
        assert!(
            !before.contains(id) || *id == bootstrap_id(1),
            "{id} reused"
        );
    }
}
