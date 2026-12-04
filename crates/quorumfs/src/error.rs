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
    /// Fewer nodes can hold a copy than the cache's `replicas`.
    #[cfg(feature = "cache")]
    #[error("fewer nodes than the cache's replicas")]
    NotEnoughReplicas,
    /// The nodes' cache memory can't hold the cache's `max_bytes` times its `replicas`.
    #[cfg(feature = "cache")]
    #[error("not enough cache memory on the nodes")]
    NotEnoughCapacity,
    /// The key plus value is larger than the cache's `max_entry_bytes`.
    #[cfg(feature = "cache")]
    #[error("entry larger than the cache's max_entry_bytes")]
    TooLarge,
    /// No cache by that name.
    #[cfg(feature = "cache")]
    #[error("no such cache")]
    NotFound,
    /// The cache exists with other settings.
    #[cfg(feature = "cache")]
    #[error("the cache exists with other settings")]
    ConfigMismatch,
    /// `put_if` found another version.
    #[cfg(feature = "cache")]
    #[error("version mismatch: the entry is at {current:?}")]
    VersionMismatch {
        /// The entry's version; `None` if absent.
        current: Option<crate::CacheVersion>,
    },
    /// The key is empty or longer than 1024 bytes.
    #[cfg(feature = "cache")]
    #[error("invalid key")]
    InvalidKey,
    /// A socket or runtime error.
    #[error(transparent)]
    Io(#[from] std::io::Error),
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
            other => Error::Control(other.to_string()),
        }
    }
}
