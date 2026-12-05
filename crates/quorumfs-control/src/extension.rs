use std::any::Any;

use quorumfs_raft::ApplyError;

use crate::ExtId;

/// What an extension's apply may depend on, besides its own state and the entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ApplyContext {
    /// The entry's log index.
    pub index: u64,
    /// The cluster epoch: the top bits of ids the extension derives from `index`.
    pub cluster_epoch: u64,
    /// The cluster's active wire protocol version. Behaviour that a node speaking only an
    /// older version wouldn't share must wait for it: every voter applies alike.
    pub proto: u16,
}

impl ApplyContext {
    /// An id unique across the cluster's lifetime: `(cluster_epoch << 48) | index`.
    pub fn unique_id(&self) -> u64 {
        crate::state::epoch_id(self.cluster_epoch, self.index)
    }
}

/// An extension's part of the control group: its state, entries and snapshot section.
///
/// Internal: `Store` and `Cache` implement it. Membership notifications, coordination run
/// by the control leader, a `NodeMeta` section and a `leave()` hook join this trait with
/// the extensions that need them.
pub trait ControlExtension: Any + Send + Sync {
    /// The extension's fixed id.
    fn id(&self) -> ExtId;

    /// Empty state of the same extension, set up alike: for a replica that starts again
    /// under a new Raft id.
    fn fresh(&self) -> Box<dyn ControlExtension>;

    /// Apply one of the extension's entries. Must be deterministic: every voter applies the
    /// same entries in the same order and must reach the same state and reply. Check the
    /// entry's preconditions and refuse it in the reply if they no longer hold; return `Err`
    /// only if the replica can't go on.
    fn apply(&mut self, ctx: &ApplyContext, payload: &[u8]) -> Result<Vec<u8>, ApplyError>;

    /// The format version [`snapshot`](Self::snapshot) writes while the cluster's active
    /// protocol version is `proto`: one every node speaking `proto` can read.
    fn snapshot_format(&self, proto: u16) -> u16;

    /// Encode the extension's whole state, in [`snapshot_format(proto)`](Self::snapshot_format):
    /// its snapshot section.
    fn snapshot(&self, proto: u16) -> Vec<u8>;

    /// Replace the state with a section written in `format`. Support the current and the
    /// previous format.
    fn restore(&mut self, format: u16, section: &[u8]) -> Result<(), ApplyError>;

    /// The control group is starting again from this state, after losing its majority:
    /// `ctx` holds the new cluster epoch and the index the new group starts at. Make the
    /// state safe to go on from, given that the lost voters may have applied entries this
    /// state lacks; the extension reconciles the rest with what nodes report afterwards.
    fn recovered(&mut self, ctx: &ApplyContext) {
        let _ = ctx;
    }
}
