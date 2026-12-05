//! Membership for quorumfs: which nodes are alive.
//!
//! [Foca](https://docs.rs/foca) (SWIM with suspicion) is a state machine with no I/O; this
//! crate owns its socket, timers and event loop ([`Membership`]), and adds:
//!
//! - node identity with incarnation and renewal ([`NodeId`], [`ProcessId`]), so a renewed
//!   node is told apart from a restarted one;
//! - gossip authentication: HMAC-SHA256 over every datagram, with cluster and profile
//!   checks, a timestamp window and replay protection;
//! - [`NodeMeta`] broadcasts, and [`Discovery`] of seeds.
//!
//! Membership is a hint, not the source of truth for ownership.
//!
//! Internal crate: use the `quorumfs` crate instead.

mod discovery;
mod event;
mod id;
mod meta;
mod node;
mod profile;
mod wire;

pub use discovery::Discovery;
pub use event::{Member, MembershipEvent};
pub use id::{NodeId, ProcessId};
pub use meta::{MAX_META_BYTES, NodeMeta, ProtoRange};
pub use node::{Membership, MembershipConfig, MembershipError};
pub use profile::{Extension, Profile};
