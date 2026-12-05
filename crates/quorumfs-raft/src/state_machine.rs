use std::io;
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use futures_util::{Stream, TryStreamExt};
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftStateMachine};
use openraft::{EntryPayload, OptionalSend, RaftSnapshotBuilder};

use crate::{GroupConfig, LogId, Reply, Snapshot, SnapshotMeta, StoredMembership};

/// Why a state machine refused to apply or restore. Fatal for the group: it stops rather
/// than let replicas diverge.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ApplyError(pub String);

/// A snapshot as a group holds it: a cheap handle on the state at one index. It crosses
/// the network one record at a time and is rebuilt record by record on the other side, so
/// neither side holds a second, encoded copy of the whole state.
pub trait SnapshotData: Clone + Send + Sync + 'static {
    /// Rebuilds a snapshot from its records as they arrive.
    type Builder: SnapshotBuilder<Self>;

    /// The snapshot's encoded records, in order, each at most
    /// [`MAX_MESSAGE_BYTES`](quorumfs_transport::MAX_MESSAGE_BYTES).
    fn records(&self) -> impl Iterator<Item = Bytes> + Send + '_;
}

/// Rebuilds a snapshot from its records.
pub trait SnapshotBuilder<D>: Default + Send + 'static {
    /// Take the next record.
    fn push(&mut self, record: &[u8]) -> Result<(), ApplyError>;

    /// The snapshot, after the last record.
    fn finish(self) -> Result<D, ApplyError>;
}

/// The largest record of an [`Encoded`] snapshot.
const ENCODED_RECORD: usize = 1 << 20;

/// A snapshot that is one encoded blob, sent in records of up to 1 MiB: for small states,
/// such as the control group's.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Encoded(pub Bytes);

impl SnapshotData for Encoded {
    type Builder = EncodedBuilder;

    fn records(&self) -> impl Iterator<Item = Bytes> + Send + '_ {
        (0..self.0.len()).step_by(ENCODED_RECORD).map(|start| {
            self.0
                .slice(start..(start + ENCODED_RECORD).min(self.0.len()))
        })
    }
}

/// Rebuilds an [`Encoded`] snapshot.
#[derive(Debug, Default)]
pub struct EncodedBuilder(Vec<u8>);

impl SnapshotBuilder<Encoded> for EncodedBuilder {
    fn push(&mut self, record: &[u8]) -> Result<(), ApplyError> {
        self.0.extend_from_slice(record);
        Ok(())
    }

    fn finish(self) -> Result<Encoded, ApplyError> {
        Ok(Encoded(Bytes::from(self.0)))
    }
}

/// A group's replicated state: what every replica applies identically.
pub trait StateMachine: Send + Sync + 'static {
    /// The state's snapshots.
    type Snapshot: SnapshotData;

    /// Apply the committed command at log `index`. Must be deterministic: the same commands
    /// in the same order give the same state and replies on every replica. Refusing a
    /// command is a normal reply; an `Err` means the replica can't go on.
    fn apply(&mut self, index: u64, command: &[u8]) -> Result<Vec<u8>, ApplyError>;

    /// A snapshot of the whole state. Called with the state locked, so it should be cheap.
    fn snapshot(&self) -> Self::Snapshot;

    /// Replace the whole state with a snapshot's.
    fn restore(&mut self, snapshot: &Self::Snapshot) -> Result<(), ApplyError>;
}

struct SmInner<S: StateMachine> {
    state: S,
    last_applied: Option<LogId>,
    membership: StoredMembership,
    current: Option<Snapshot<S::Snapshot>>,
}

/// Adapts a [`StateMachine`] to openraft. Cheap to clone; clones share the state.
pub struct GroupStore<S: StateMachine> {
    inner: Arc<Mutex<SmInner<S>>>,
}

impl<S: StateMachine> Clone for GroupStore<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<S: StateMachine> GroupStore<S> {
    /// Wrap the initial state.
    pub fn new(state: S) -> Self {
        Self {
            inner: Arc::new(Mutex::new(SmInner {
                state,
                last_applied: None,
                membership: StoredMembership::default(),
                current: None,
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, SmInner<S>> {
        self.inner.lock().expect("state machine lock")
    }

    /// Read the applied state.
    pub fn read<R>(&self, f: impl FnOnce(&S) -> R) -> R {
        f(&self.lock().state)
    }

    /// The index of the last applied entry.
    pub fn applied_index(&self) -> Option<u64> {
        self.lock().last_applied.map(|id| id.index())
    }
}

impl<S: StateMachine> RaftSnapshotBuilder<GroupConfig> for GroupStore<S> {
    type SnapshotData = S::Snapshot;

    async fn build_snapshot(&mut self) -> Result<Snapshot<S::Snapshot>, io::Error> {
        let mut inner = self.lock();
        let snapshot = Snapshot {
            meta: SnapshotMeta {
                last_log_id: inner.last_applied,
                last_membership: inner.membership.clone(),
            },
            snapshot: inner.state.snapshot(),
        };
        inner.current = Some(snapshot.clone());
        Ok(snapshot)
    }
}

impl<S: StateMachine> RaftStateMachine<GroupConfig> for GroupStore<S> {
    type SnapshotData = S::Snapshot;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), io::Error> {
        let inner = self.lock();
        Ok((inner.last_applied, inner.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<GroupConfig>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let log_id = entry.log_id();
            let reply = {
                let mut inner = self.lock();
                inner.last_applied = Some(log_id);
                match entry.payload {
                    EntryPayload::Blank => Reply::default(),
                    EntryPayload::Normal(command) => Reply(
                        inner
                            .state
                            .apply(log_id.index(), &command.0)
                            .map_err(io::Error::other)?,
                    ),
                    EntryPayload::Membership(membership) => {
                        inner.membership = StoredMembership::new(Some(log_id), membership);
                        Reply::default()
                    }
                }
            };
            if let Some(responder) = responder {
                responder.send(reply);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: S::Snapshot,
    ) -> Result<(), io::Error> {
        let mut inner = self.lock();
        inner.state.restore(&snapshot).map_err(io::Error::other)?;
        inner.last_applied = meta.last_log_id;
        inner.membership = meta.last_membership.clone();
        inner.current = Some(Snapshot {
            meta: meta.clone(),
            snapshot,
        });
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot<S::Snapshot>>, io::Error> {
        Ok(self.lock().current.clone())
    }
}
