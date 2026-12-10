//! Best-effort notifications between quorumfs nodes.
//!
//! A notification is sent to a name, one-to-one or one-to-many, with a TTL, string
//! attributes and an opaque payload. Subscriptions take the notifications of a name whose
//! attributes match their [`Filter`].
//!
//! - **One-to-one:** exactly one matching subscription receives it, at most once.
//! - **One-to-many:** every matching subscription receives its own copy, at most once,
//!   until the TTL ends, including subscriptions made after it was published.
//!
//! Each notification stays in its publisher's memory until it is delivered or expires.
//! Subscribers register their subscriptions with every peer, as soft state they renew;
//! publishers send to them over transport service 6 ([`NOTIFY_SERVICE`]), one ordered
//! sending task per subscriber process. Only membership and the transport are used: no
//! control group, no Raft.
//!
//! Internal crate: use the `quorumfs` crate instead.

mod model;
mod node;
mod subscription;
mod wire;

pub use model::{
    BUFFER_BYTES, BUFFER_NOTIFICATIONS, DEFAULT_TTL, Delivery, Filter, MAX_ATTR_BYTES, MAX_ATTRS,
    MAX_CONDITIONS, MAX_NAME_BYTES, MAX_PAYLOAD_BYTES, MAX_SUBSCRIPTIONS, MAX_TTL, Notification,
    NotificationId, NotifyError, Received,
};
pub use node::{ENTRY_OVERHEAD, NotifyNode, NotifySettings, NotifyStats};
pub use subscription::Subscription;
pub use wire::NOTIFY_SERVICE;
