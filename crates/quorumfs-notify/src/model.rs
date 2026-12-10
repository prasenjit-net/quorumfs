//! Names, attributes, filters and their limits: what a notification is, apart from how it
//! travels.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use bytes::Bytes;
use quorumfs_membership::ProcessId;
use serde::{Deserialize, Serialize};

/// The longest notification name, in bytes.
pub const MAX_NAME_BYTES: usize = 255;
/// The largest payload, in bytes.
pub const MAX_PAYLOAD_BYTES: usize = 64 << 10;
/// The most attributes on one notification.
pub const MAX_ATTRS: usize = 32;
/// The most bytes of attribute keys plus values on one notification, and of condition
/// keys plus values in one filter.
pub const MAX_ATTR_BYTES: usize = 4 << 10;
/// The most conditions in one filter.
pub const MAX_CONDITIONS: usize = 16;
/// The longest TTL.
pub const MAX_TTL: Duration = Duration::from_secs(3600);
/// The TTL of a notification that doesn't set one.
pub const DEFAULT_TTL: Duration = Duration::from_secs(30);
/// The most subscriptions one node holds at once.
pub const MAX_SUBSCRIPTIONS: usize = 256;
/// The most notifications one subscription's buffer holds.
pub const BUFFER_NOTIFICATIONS: usize = 1024;
/// The most payload and attribute bytes one subscription's buffer holds.
pub const BUFFER_BYTES: usize = 4 << 20;

/// Why a notification call failed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum NotifyError {
    /// An invalid name, TTL or filter.
    #[error("invalid: {0}")]
    Config(String),
    /// The payload or the attributes are over their limits.
    #[error("the payload or the attributes are over their limits")]
    TooLarge,
    /// This node's limits are full: its notification memory, for a publish, or its
    /// subscriptions, for a subscribe.
    #[error("this node's notification memory or subscriptions are full")]
    Overloaded,
    /// The node has stopped, or left the cluster.
    #[error("notifications have stopped on this node")]
    Shutdown,
}

/// How a notification is delivered. Encoded on the wire: variants are append-only.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Delivery {
    /// Exactly one matching subscription receives it, at most once.
    OneToOne,
    /// Every matching subscription receives its own copy, at most once, until the TTL ends.
    OneToMany,
}

impl Delivery {
    /// The metric label value: `one_to_one` or `one_to_many`.
    pub fn label(self) -> &'static str {
        match self {
            Delivery::OneToOne => "one_to_one",
            Delivery::OneToMany => "one_to_many",
        }
    }
}

/// A notification's identity: the process that published it, and its number there.
/// Unique in the cluster, and increasing in publish order on each publisher.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NotificationId {
    publisher: ProcessId,
    seq: u64,
}

impl NotificationId {
    pub(crate) fn new(publisher: ProcessId, seq: u64) -> Self {
        Self { publisher, seq }
    }

    /// The process that published it.
    pub fn publisher(&self) -> ProcessId {
        self.publisher
    }

    /// Its number on its publisher: 1 for the first one published, then increasing.
    pub fn seq(&self) -> u64 {
        self.seq
    }
}

impl fmt::Display for NotificationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.publisher, self.seq)
    }
}

/// A notification to publish: its delivery, TTL, attributes and payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notification {
    pub(crate) delivery: Delivery,
    pub(crate) attrs: BTreeMap<String, String>,
    pub(crate) payload: Bytes,
    pub(crate) ttl: Duration,
}

impl Notification {
    fn new(delivery: Delivery, payload: Bytes) -> Self {
        Self {
            delivery,
            attrs: BTreeMap::new(),
            payload,
            ttl: DEFAULT_TTL,
        }
    }

    /// A notification that exactly one matching subscription receives, at most once.
    pub fn one_to_one(payload: impl Into<Bytes>) -> Self {
        Self::new(Delivery::OneToOne, payload.into())
    }

    /// A notification that every matching subscription receives, at most once each,
    /// including subscriptions made after it was published, until its TTL ends.
    pub fn one_to_many(payload: impl Into<Bytes>) -> Self {
        Self::new(Delivery::OneToMany, payload.into())
    }

    /// Set attribute `key` to `value`, which filters match on.
    pub fn attr(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.attrs.insert(key.into(), value.into());
        self
    }

    /// How long the notification lives, on the publisher's clock, from the moment it is
    /// published. More than zero and at most 1 hour; default 30 s.
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    /// Its delivery.
    pub fn delivery(&self) -> Delivery {
        self.delivery
    }

    /// Its attributes.
    pub fn attrs(&self) -> &BTreeMap<String, String> {
        &self.attrs
    }

    /// Its payload.
    pub fn payload(&self) -> &Bytes {
        &self.payload
    }

    /// Its TTL.
    pub fn time_to_live(&self) -> Duration {
        self.ttl
    }

    /// Check the limits: `Config` for the TTL, `TooLarge` for the payload and attributes.
    pub(crate) fn check(&self) -> Result<(), NotifyError> {
        if self.ttl.is_zero() || self.ttl > MAX_TTL {
            return Err(NotifyError::Config(format!(
                "a TTL must be more than zero and at most {} s",
                MAX_TTL.as_secs()
            )));
        }
        if self.payload.len() > MAX_PAYLOAD_BYTES || !attrs_fit(&self.attrs) {
            return Err(NotifyError::TooLarge);
        }
        Ok(())
    }
}

/// Bytes of keys plus values.
pub(crate) fn attr_bytes(attrs: &BTreeMap<String, String>) -> usize {
    attrs.iter().map(|(k, v)| k.len() + v.len()).sum()
}

/// Whether attributes are within [`MAX_ATTRS`] and [`MAX_ATTR_BYTES`].
pub(crate) fn attrs_fit(attrs: &BTreeMap<String, String>) -> bool {
    attrs.len() <= MAX_ATTRS && attr_bytes(attrs) <= MAX_ATTR_BYTES
}

/// Check a notification name: 1 to [`MAX_NAME_BYTES`] bytes.
pub(crate) fn check_name(name: &str) -> Result<(), NotifyError> {
    if name.is_empty() || name.len() > MAX_NAME_BYTES {
        return Err(NotifyError::Config(format!(
            "a notification name must be 1 to {MAX_NAME_BYTES} bytes"
        )));
    }
    Ok(())
}

/// One condition of a [`Filter`]. Encoded on the wire: variants are append-only.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum Condition {
    /// The attribute is present and equal to the value.
    Eq(String, String),
    /// The attribute is present and its value contains the substring.
    Contains(String, String),
    /// The attribute is present.
    Exists(String),
}

impl Condition {
    fn matches(&self, attrs: &BTreeMap<String, String>) -> bool {
        match self {
            Condition::Eq(k, v) => attrs.get(k) == Some(v),
            Condition::Contains(k, s) => attrs.get(k).is_some_and(|v| v.contains(s.as_str())),
            Condition::Exists(k) => attrs.contains_key(k),
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Condition::Eq(k, v) | Condition::Contains(k, v) => k.len() + v.len(),
            Condition::Exists(k) => k.len(),
        }
    }
}

/// Which notifications a subscription receives: a conjunction of conditions on their
/// attributes. Matching is case-sensitive and byte-wise.
///
/// ```
/// # use quorumfs_notify::Filter;
/// let filter = Filter::all().eq("tenant", "42").contains("kind", "warm").exists("region");
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Filter {
    conditions: Vec<Condition>,
}

impl Filter {
    /// The empty filter: it matches every notification.
    pub fn all() -> Self {
        Self::default()
    }

    /// Also require attribute `key` to be present and equal to `value`.
    pub fn eq(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.conditions
            .push(Condition::Eq(key.into(), value.into()));
        self
    }

    /// Also require attribute `key` to be present with a value that contains `substring`.
    pub fn contains(mut self, key: impl Into<String>, substring: impl Into<String>) -> Self {
        self.conditions
            .push(Condition::Contains(key.into(), substring.into()));
        self
    }

    /// Also require attribute `key` to be present, with any value.
    pub fn exists(mut self, key: impl Into<String>) -> Self {
        self.conditions.push(Condition::Exists(key.into()));
        self
    }

    /// Whether a notification with `attrs` matches every condition.
    pub fn matches(&self, attrs: &BTreeMap<String, String>) -> bool {
        self.conditions.iter().all(|c| c.matches(attrs))
    }

    /// Check the limits: at most [`MAX_CONDITIONS`] conditions, and [`MAX_ATTR_BYTES`] of
    /// keys plus values.
    pub(crate) fn check(&self) -> Result<(), NotifyError> {
        if self.conditions.len() > MAX_CONDITIONS {
            return Err(NotifyError::Config(format!(
                "a filter has at most {MAX_CONDITIONS} conditions"
            )));
        }
        if self.conditions.iter().map(Condition::bytes).sum::<usize>() > MAX_ATTR_BYTES {
            return Err(NotifyError::Config(format!(
                "a filter's keys and values are at most {MAX_ATTR_BYTES} bytes in all"
            )));
        }
        Ok(())
    }
}

/// A notification a subscription received.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Received {
    /// Its identity.
    pub id: NotificationId,
    /// Its delivery.
    pub delivery: Delivery,
    /// Its attributes.
    pub attrs: BTreeMap<String, String>,
    /// Its payload.
    pub payload: Bytes,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attrs(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn filters_are_conjunctions() {
        let a = attrs(&[("tenant", "42"), ("kind", "warmup")]);
        assert!(Filter::all().matches(&a));
        assert!(Filter::all().matches(&BTreeMap::new()));
        assert!(Filter::all().eq("tenant", "42").matches(&a));
        assert!(!Filter::all().eq("tenant", "4").matches(&a));
        assert!(Filter::all().contains("kind", "warm").matches(&a));
        assert!(Filter::all().contains("kind", "").matches(&a));
        assert!(!Filter::all().contains("region", "").matches(&a));
        assert!(!Filter::all().contains("kind", "Warm").matches(&a));
        assert!(Filter::all().exists("tenant").exists("kind").matches(&a));
        assert!(
            !Filter::all()
                .eq("tenant", "42")
                .exists("region")
                .matches(&a)
        );
    }

    #[test]
    fn limits() {
        assert!(check_name("").is_err());
        assert!(check_name(&"n".repeat(MAX_NAME_BYTES)).is_ok());
        assert!(check_name(&"n".repeat(MAX_NAME_BYTES + 1)).is_err());

        let ok = Notification::one_to_one(vec![0; MAX_PAYLOAD_BYTES]);
        assert_eq!(ok.check(), Ok(()));
        let big = Notification::one_to_one(vec![0; MAX_PAYLOAD_BYTES + 1]);
        assert_eq!(big.check(), Err(NotifyError::TooLarge));
        let mut many = Notification::one_to_many("x");
        for i in 0..=MAX_ATTRS {
            many = many.attr(format!("k{i}"), "v");
        }
        assert_eq!(many.check(), Err(NotifyError::TooLarge));
        let long = Notification::one_to_many("x").attr("k", "v".repeat(MAX_ATTR_BYTES));
        assert_eq!(long.check(), Err(NotifyError::TooLarge));
        for ttl in [Duration::ZERO, MAX_TTL + Duration::from_millis(1)] {
            let n = Notification::one_to_one("x").ttl(ttl);
            assert!(matches!(n.check(), Err(NotifyError::Config(_))));
        }
        assert_eq!(Notification::one_to_one("x").ttl(MAX_TTL).check(), Ok(()));

        let mut filter = Filter::all();
        for i in 0..MAX_CONDITIONS {
            filter = filter.exists(format!("k{i}"));
        }
        assert_eq!(filter.check(), Ok(()));
        assert!(filter.exists("one more").check().is_err());
        assert!(
            Filter::all()
                .eq("k", "v".repeat(MAX_ATTR_BYTES))
                .check()
                .is_err()
        );
    }
}
