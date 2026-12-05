//! Namespace settings, versions, read modes and errors.

use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Which API a namespace belongs to. Both kinds run the same state machine; the kind fixes
/// the key rules and which handle can open it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum NamespaceKind {
    /// A key-value store.
    Kv,
    /// A volume of files.
    Volume,
}

/// The longest key, in bytes.
pub const MAX_KEY_BYTES: usize = 1024;

/// The largest `max_write_bytes`: one command must fit in one Raft message with room to
/// spare.
pub const MAX_WRITE_BYTES: u64 = (quorumfs_transport::MAX_MESSAGE_BYTES / 2) as u64;

/// The smallest default `max_log_bytes`.
const MIN_LOG_BYTES: u64 = 16 << 20;

/// A key's version: the revision (log index) of the write that last changed it.
/// `Version(0)` means absent.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
pub struct Version(pub u64);

impl Version {
    /// The version of an absent key.
    pub const ABSENT: Version = Version(0);
}

/// How a read is served.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ReadMode {
    /// The leader confirms with a quorum that it still leads, then reads: never older than
    /// a completed write.
    #[default]
    Linearizable,
    /// The leader reads under its Raft leader lease, with no round trip to a quorum. Safe
    /// only under the timing assumptions (bounded clock drift and pauses); when the lease
    /// has lapsed, the leader confirms with a quorum as for
    /// [`ReadMode::Linearizable`].
    Lease,
    /// This node's replica, or the closest one if it holds none. May be stale.
    Local,
}

/// A namespace's settings, fixed when it is created.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceSpec {
    /// Cap on keys plus values, checked in apply.
    pub max_bytes: u64,
    /// Voters in the namespace's Raft group.
    pub replicas: u8,
    /// Largest data in one command.
    pub max_write_bytes: u64,
    /// Cap on the unpurged log; a snapshot is taken at half of it.
    pub max_log_bytes: u64,
    /// Read mode when the caller doesn't pass one.
    pub default_read: ReadMode,
    /// Node tag the replicas are spread across when possible.
    pub spread_by: Option<String>,
    /// How long a replica's node may go without a node lease before the replica is
    /// replaced. A replica whose process restarted is replaced at once.
    pub replace_after: Duration,
}

impl NamespaceSpec {
    /// Defaults for a namespace of `kind` holding up to `max_bytes`: 3 replicas spread by
    /// `zone`, replaced after 30 s without a node lease, linearizable reads, writes up to 1 MiB (KV) or 8 MiB (volumes), and a log of
    /// `max_bytes / 4`, at least 16 MiB.
    pub fn new(kind: NamespaceKind, max_bytes: u64) -> Self {
        Self {
            max_bytes,
            replicas: 3,
            max_write_bytes: match kind {
                NamespaceKind::Kv => 1 << 20,
                NamespaceKind::Volume => 8 << 20,
            },
            max_log_bytes: (max_bytes / 4).max(MIN_LOG_BYTES),
            default_read: ReadMode::Linearizable,
            spread_by: Some("zone".into()),
            replace_after: Duration::from_secs(30),
        }
    }

    /// Check the settings.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_bytes == 0 {
            return Err("max_bytes must be above zero".into());
        }
        if self.replicas == 0 {
            return Err("replicas must be at least 1".into());
        }
        if self.max_write_bytes == 0 || self.max_write_bytes > MAX_WRITE_BYTES {
            return Err(format!(
                "max_write_bytes must be between 1 and {MAX_WRITE_BYTES}"
            ));
        }
        if self.max_log_bytes < 2 * self.max_write_bytes {
            return Err("max_log_bytes must be at least twice max_write_bytes".into());
        }
        Ok(())
    }

    /// Bytes reserved on each node holding a replica: the data and the log.
    pub fn reservation(&self) -> u64 {
        self.max_bytes.saturating_add(self.max_log_bytes)
    }
}

/// What [`force_recover`](crate::StoreNode::force_recover) did.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recovery {
    /// The namespace's new epoch.
    pub epoch: u64,
    /// The revision the namespace starts again from: the survivor's state, including the
    /// writes in its log that it hadn't seen committed. Writes after it are gone.
    pub revision: u64,
    /// The last revision the survivor knew to be committed. Writes acknowledged after it
    /// may be gone; writes acknowledged up to it are kept.
    pub committed: u64,
}

/// Why a store call failed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[non_exhaustive]
pub enum StoreError {
    /// Fewer nodes can take a replica than the namespace's `replicas`.
    #[error("fewer nodes can take a replica than the namespace's replicas")]
    NotEnoughReplicas,
    /// The command's data is larger than `max_write_bytes`.
    #[error("larger than the namespace's max_write_bytes")]
    TooLarge,
    /// No such namespace, or no such key to move.
    #[error("not found")]
    NotFound,
    /// The namespace exists with other settings, or as another kind.
    #[error("the namespace exists with other settings or as another kind")]
    ConfigMismatch,
    /// The key is empty or longer than 1,024 bytes.
    #[error("invalid key")]
    InvalidKey,
    /// The path breaks the volume path rules: UTF-8, `/`-separated, no leading `/`, no
    /// empty, `.` or `..` segments, 1 to 1,024 bytes.
    #[error("invalid path")]
    InvalidPath,
    /// A conditional write found the key at another version ([`Version::ABSENT`] if
    /// absent).
    #[error("version mismatch: the key is at {current:?}")]
    VersionMismatch {
        /// The key's version.
        current: Version,
    },
    /// The write would take the namespace past `max_bytes`.
    #[error("the namespace's max_bytes would be exceeded")]
    QuotaExceeded,
    /// A newer lease holder has written with a higher fencing token.
    #[error("fenced by a newer lease holder")]
    Fenced,
    /// The cluster's profile lacks the namespace kind's extension.
    #[error("the cluster's profile doesn't enable this kind of namespace")]
    NotEnabled,
    /// The call didn't finish in time. A write may or may not have happened.
    #[error("timed out")]
    Timeout,
    /// The node is shutting down.
    #[error("the node is shutting down")]
    Shutdown,
    /// The settings are invalid.
    #[error("invalid settings: {0}")]
    Config(String),
    /// No node could take over this node's replicas before it leaves.
    #[error("no node could take over this node's replicas")]
    NoReplacementTarget,
    /// `force_recover` was refused: a majority of the namespace's replicas is alive, or
    /// none is.
    #[error("recovery refused: {0}")]
    RecoveryRefused(String),
    /// `restore_namespace` found a namespace by that name already.
    #[error("the namespace exists")]
    Exists,
}
