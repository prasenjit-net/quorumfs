use quorumfs_control::ControlError;
use quorumfs_membership::{MembershipError, Profile};
use quorumfs_transport::TransportError;

/// Why a quorumfs call failed.
///
/// `#[non_exhaustive]`: later milestones and extensions add variants, so matches need a
/// wildcard arm.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The builder's settings are invalid.
    #[error("invalid configuration: {0}")]
    Config(String),
    /// The cluster has shut down, after `leave()`.
    #[error("the cluster has shut down")]
    Shutdown,
    /// The cluster runs another profile than this node: `join()` or `bootstrap()` found a
    /// cluster whose nodes enable other extensions.
    #[error("the cluster runs profile {}, this node runs {ours}", theirs.map_or("unknown".to_owned(), |p| p.to_string()))]
    ProfileMismatch {
        /// This node's profile.
        ours: Profile,
        /// The cluster's profile; `None` if it names an extension this version doesn't
        /// know.
        theirs: Option<Profile>,
    },
    /// `leave()` found no node to take over this node's duties within `leave_timeout`.
    #[error("no node could take over this node's duties")]
    NoReplacementTarget,
    /// The control group refused a request, or no control leader could be reached.
    #[error("control group: {0}")]
    Control(String),
    /// The QUIC transport failed, for example to bind or to load TLS settings.
    #[error(transparent)]
    Transport(TransportError),
    /// Membership failed to start.
    #[error(transparent)]
    Membership(MembershipError),
    /// The call needs an extension this cluster's profile doesn't enable, such as a cache
    /// call on a cluster built without `.with(Extension::Cache)`.
    #[error("the cluster's profile doesn't enable this extension")]
    NotEnabled,
    /// The call didn't finish in time. A write that times out may or may not have
    /// happened.
    #[error("timed out")]
    Timeout,
    /// Fewer nodes can hold a copy than the cache's or namespace's `replicas`: too few
    /// nodes, or too few with room in their `cache_memory` or `store_memory`.
    #[cfg(any(feature = "cache", feature = "kv", feature = "volumes"))]
    #[error("fewer nodes can take a copy than the replicas asked for")]
    NotEnoughReplicas,
    /// The nodes' cache memory can't hold the cache's `max_bytes` times its `replicas`.
    #[cfg(feature = "cache")]
    #[error("not enough cache memory on the nodes")]
    NotEnoughCapacity,
    /// The key plus value is larger than the cache's `max_entry_bytes`, a write's data is
    /// larger than the namespace's `max_write_bytes`, or a notification's payload or
    /// attributes are over their limits.
    #[cfg(any(
        feature = "cache",
        feature = "kv",
        feature = "volumes",
        feature = "notifications"
    ))]
    #[error(
        "larger than the cache's max_entry_bytes, the namespace's max_write_bytes or a notification's limits"
    )]
    TooLarge,
    /// No cache or namespace by that name.
    #[cfg(any(feature = "cache", feature = "kv", feature = "volumes"))]
    #[error("no such cache or namespace")]
    NotFound,
    /// The cache or namespace exists with other settings, or the namespace as another
    /// kind.
    #[cfg(any(feature = "cache", feature = "kv", feature = "volumes"))]
    #[error("it exists with other settings")]
    ConfigMismatch,
    /// `put_if` found another version.
    #[cfg(feature = "cache")]
    #[error("version mismatch: the entry is at {current:?}")]
    VersionMismatch {
        /// The entry's version; `None` if absent.
        current: Option<crate::CacheVersion>,
    },
    /// A conditional write to a KV namespace or a volume (`put_if`, `delete_if`,
    /// `write_if`) found the key or file at another version.
    #[cfg(any(feature = "kv", feature = "volumes"))]
    #[error("version mismatch: it is at {current:?}")]
    NamespaceVersionMismatch {
        /// The key's or file's version; `None` if absent.
        current: Option<crate::Version>,
    },
    /// The path breaks the volume path rules: UTF-8, `/`-separated, no leading `/`, no
    /// empty, `.` or `..` segments, 1 to 1,024 bytes.
    #[cfg(feature = "volumes")]
    #[error("invalid path")]
    InvalidPath,
    /// The key is empty or longer than 1024 bytes.
    #[cfg(any(feature = "cache", feature = "kv", feature = "volumes"))]
    #[error("invalid key")]
    InvalidKey,
    /// The write would take the namespace past its `max_bytes`.
    #[cfg(any(feature = "kv", feature = "volumes"))]
    #[error("the namespace's max_bytes would be exceeded")]
    QuotaExceeded,
    /// A newer lease holder has written to the namespace with a higher fencing token.
    #[cfg(any(feature = "kv", feature = "volumes"))]
    #[error("fenced by a newer lease holder")]
    Fenced,
    /// `force_recover` was refused: a majority of the namespace's replicas is alive (the
    /// caller may be cut off from them), or none is.
    #[cfg(any(feature = "kv", feature = "volumes"))]
    #[error("recovery refused: {0}")]
    RecoveryRefused(String),
    /// `force_recover_control` was refused: the control group may still have a majority,
    /// a voter asserted dead is alive, this node isn't a control voter, or not every node
    /// speaks protocol 2 yet.
    #[error("control recovery refused: {0}")]
    ControlRecoveryRefused(String),
    /// `restore_namespace` found a namespace by that name already.
    #[cfg(any(feature = "kv", feature = "volumes"))]
    #[error("the namespace exists")]
    NamespaceExists,
    /// A socket or runtime error.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// This node's notification limits are full: `publish` found its
    /// `notification_memory` full, or `subscribe` found it holding 256 subscriptions.
    #[cfg(feature = "notifications")]
    #[error("this node's notification memory or subscriptions are full")]
    Overloaded,
}

#[cfg(feature = "notifications")]
impl From<quorumfs_notify::NotifyError> for Error {
    fn from(e: quorumfs_notify::NotifyError) -> Self {
        use quorumfs_notify::NotifyError;
        match e {
            NotifyError::Config(msg) => Error::Config(msg),
            NotifyError::TooLarge => Error::TooLarge,
            NotifyError::Overloaded => Error::Overloaded,
            // Shutdown, and anything newer.
            _ => Error::Shutdown,
        }
    }
}

impl From<TransportError> for Error {
    fn from(e: TransportError) -> Self {
        match e {
            TransportError::Io(io) => Error::Io(io),
            other => Error::Transport(other),
        }
    }
}

impl From<MembershipError> for Error {
    fn from(e: MembershipError) -> Self {
        match e {
            MembershipError::Config(msg) => Error::Config(msg),
            MembershipError::Shutdown => Error::Shutdown,
            MembershipError::Io(io) => Error::Io(io),
            MembershipError::ProfileMismatch { ours, theirs } => {
                Error::ProfileMismatch { ours, theirs }
            }
            other => Error::Membership(other),
        }
    }
}

impl From<ControlError> for Error {
    fn from(e: ControlError) -> Self {
        match e {
            ControlError::ProfileMismatch { ours, theirs } => {
                Error::ProfileMismatch { ours, theirs }
            }
            ControlError::NoReplacementTarget => Error::NoReplacementTarget,
            ControlError::Membership(e) => e.into(),
            ControlError::Transport(e) => e.into(),
            ControlError::Config(msg) => Error::Config(msg),
            ControlError::Shutdown => Error::Shutdown,
            ControlError::RecoveryRefused(why) => Error::ControlRecoveryRefused(why),
            other => Error::Control(other.to_string()),
        }
    }
}
