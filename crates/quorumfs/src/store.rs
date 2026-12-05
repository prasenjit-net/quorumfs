//! What KV namespaces and volumes share (features `kv` and `volumes`).

use quorumfs_store::StoreError;

pub use quorumfs_store::{DirSink, ReadMode, Recovery, SnapshotSink, Version};

use crate::Error;

impl From<StoreError> for Error {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::NotEnoughReplicas => Error::NotEnoughReplicas,
            StoreError::TooLarge => Error::TooLarge,
            StoreError::NotFound => Error::NotFound,
            StoreError::ConfigMismatch => Error::ConfigMismatch,
            StoreError::InvalidKey => Error::InvalidKey,
            #[cfg(feature = "volumes")]
            StoreError::InvalidPath => Error::InvalidPath,
            StoreError::QuotaExceeded => Error::QuotaExceeded,
            StoreError::Fenced => Error::Fenced,
            StoreError::NotEnabled => Error::NotEnabled,
            StoreError::Timeout => Error::Timeout,
            StoreError::Shutdown => Error::Shutdown,
            StoreError::Config(msg) => Error::Config(msg),
            StoreError::NoReplacementTarget => Error::NoReplacementTarget,
            StoreError::RecoveryRefused(why) => Error::RecoveryRefused(why),
            StoreError::Exists => Error::NamespaceExists,
            StoreError::VersionMismatch { current } => Error::NamespaceVersionMismatch {
                current: (current != Version::ABSENT).then_some(current),
            },
            other => Error::Config(other.to_string()),
        }
    }
}
