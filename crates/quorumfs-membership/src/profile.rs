use std::fmt;

use serde::{Deserialize, Serialize};

/// An optional part of quorumfs that a cluster's profile can include.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Extension {
    /// Replicated key-value namespaces.
    Kv,
    /// Replicated volumes with a file API.
    Volumes,
    /// The partitioned in-memory cache.
    Cache,
}

impl Extension {
    /// Every extension, in bit order.
    pub const ALL: [Extension; 3] = [Extension::Kv, Extension::Volumes, Extension::Cache];

    const fn bit(self) -> u8 {
        match self {
            Extension::Kv => 1,
            Extension::Volumes => 2,
            Extension::Cache => 4,
        }
    }

    /// The extension's name, as used in feature names and logs.
    pub const fn name(self) -> &'static str {
        match self {
            Extension::Kv => "kv",
            Extension::Volumes => "volumes",
            Extension::Cache => "cache",
        }
    }
}

/// A cluster's set of extensions, fixed at bootstrap. Every node in a cluster has the same
/// profile; gossip from a node with another profile is dropped.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Profile(u8);

impl Profile {
    /// The core alone.
    pub const CORE: Profile = Profile(0);

    /// This profile plus `ext`.
    pub const fn with(self, ext: Extension) -> Self {
        Profile(self.0 | ext.bit())
    }

    /// Whether the profile includes `ext`.
    pub const fn contains(self, ext: Extension) -> bool {
        self.0 & ext.bit() != 0
    }

    /// The wire encoding.
    pub const fn bits(self) -> u8 {
        self.0
    }

    /// Decode a profile; `None` if it names an extension this version doesn't know.
    pub fn from_bits(bits: u8) -> Option<Self> {
        let known = Extension::ALL.iter().fold(0, |acc, e| acc | e.bit());
        (bits & !known == 0).then_some(Profile(bits))
    }

    /// The extensions in this profile.
    pub fn extensions(self) -> impl Iterator<Item = Extension> {
        Extension::ALL
            .into_iter()
            .filter(move |e| self.contains(*e))
    }
}

impl fmt::Display for Profile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("core")?;
        for ext in self.extensions() {
            write!(f, "+{}", ext.name())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profiles_compose_and_round_trip() {
        let p = Profile::CORE.with(Extension::Kv).with(Extension::Cache);
        assert!(p.contains(Extension::Kv) && p.contains(Extension::Cache));
        assert!(!p.contains(Extension::Volumes));
        assert_eq!(p.to_string(), "core+kv+cache");
        assert_eq!(Profile::from_bits(p.bits()), Some(p));
        assert_eq!(Profile::CORE.to_string(), "core");
        assert_eq!(Profile::from_bits(0x80), None);
    }
}
