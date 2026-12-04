use quorumfs_membership::MembershipError;
use quorumfs_transport::TransportError;

/// Why a quorumfs call failed.
///
/// `#[non_exhaustive]`: later milestones and extensions add variants (`ProfileMismatch`,
/// `NotEnabled`, `Timeout`, …), so matches need a wildcard arm.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The builder's settings are invalid.
    #[error("invalid configuration: {0}")]
    Config(String),
    /// The cluster has shut down, after `leave()`.
    #[error("the cluster has shut down")]
    Shutdown,
    /// The QUIC transport failed, for example to bind or to load TLS settings.
    #[error(transparent)]
    Transport(TransportError),
    /// Membership failed to start.
    #[error(transparent)]
    Membership(MembershipError),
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
            other => Error::Membership(other),
        }
    }
}
