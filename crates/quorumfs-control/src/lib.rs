//! The quorumfs control group: `ControlState`, the extension registry and the internal
//! `ControlExtension` trait, Raft ID allocation, voter repair and node leases.
//!
//! - [`ControlState`]: the replicated state machine. Core entries and one `Ext` entry kind
//!   that each extension encodes itself; snapshots with one section per extension.
//! - [`Control`]: one node's part in the control group: bootstrap or join, its Raft id,
//!   the RPCs and voter repair it runs as leader, and its node lease.
//!
//! Internal crate: use the `quorumfs` crate instead.

mod control;
mod entry;
mod extension;
mod lease;
mod rpc;
mod state;

pub use control::{Control, ControlError, ControlSettings};
pub use entry::{ControlEntry, ControlReply, ExtId, Rejection};
pub use extension::{ApplyContext, ControlExtension};
pub use lease::Lease;
pub use rpc::CONTROL_SERVICE;
pub use state::{
    ClusterInfo, ControlState, CoreState, INITIAL_PROTO, LeaseRecord, PROTO_RECOVERY,
    RecoveryRecord, bootstrap_id, id_epoch,
};
