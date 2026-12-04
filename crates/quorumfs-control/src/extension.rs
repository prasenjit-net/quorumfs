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

    /// Apply one of the extension's entries. Must be deterministic: every voter applies the
    /// same entries in the same order and must reach the same state and reply. Check the
    /// entry's preconditions and refuse it in the reply if they no longer hold; return `Err`
    /// only if the replica can't go on.
    fn apply(&mut self, ctx: &ApplyContext, payload: &[u8]) -> Result<Vec<u8>, ApplyError>;

    /// The format version of [`snapshot`](Self::snapshot)'s encoding.
    fn snapshot_format(&self) -> u16;

    /// Encode the extension's whole state: its snapshot section.
    fn snapshot(&self) -> Vec<u8>;

    /// Replace the state with a section written in `format`. Support the current and the
    /// previous format.
    fn restore(&mut self, format: u16, section: &[u8]) -> Result<(), ApplyError>;
}
