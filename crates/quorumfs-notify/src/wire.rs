//! Notification traffic between nodes: registrations and deliveries. Encoded with
//! postcard, which is not self-describing: variants and fields are append-only (add a
//! variant, never change one).

use std::collections::BTreeMap;

use quorumfs_membership::ProcessId;
use quorumfs_transport::ServiceId;
use serde::{Deserialize, Serialize};

use crate::model::{Delivery, Filter};

/// The transport service notification traffic uses. A node without notifications has no
/// handler there and answers `NoService`.
pub const NOTIFY_SERVICE: ServiceId = ServiceId(6);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Request {
    /// A process's whole set of subscriptions, replacing every older set from it. Sent
    /// when the set changes and as a renewal; an empty set ends its registration.
    Register {
        process: ProcessId,
        /// Grows with every change of the set within one process.
        version: u64,
        subs: Vec<WireSub>,
    },
    /// Notifications from `publisher` for subscriptions of process `target`, in the
    /// order they were offered.
    Deliver {
        target: ProcessId,
        publisher: ProcessId,
        /// Grows with every delivery request the publisher sends, to any process.
        request: u64,
        items: Vec<WireItem>,
    },
}

/// One subscription in a registration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WireSub {
    pub(crate) id: u64,
    pub(crate) name: String,
    pub(crate) filter: Filter,
}

/// One notification in a delivery, for some of the target's subscriptions.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct WireItem {
    pub(crate) seq: u64,
    pub(crate) delivery: Delivery,
    /// How long the notification still lives once it arrives, at the latest: its time
    /// left when sent, less the request's deadline. A request that arrives at all arrives
    /// within its deadline.
    pub(crate) window_ms: u64,
    pub(crate) attrs: BTreeMap<String, String>,
    pub(crate) payload: Vec<u8>,
    pub(crate) subs: Vec<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Response {
    /// A registration was taken, or ignored as older than the one held.
    Registered,
    /// Per item, per subscription, in request order.
    Delivered(Vec<Vec<Outcome>>),
    /// The request breaks the limits, or didn't decode.
    Invalid(String),
}

/// What a subscription did with a notification.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Outcome {
    /// It is in the subscription's buffer.
    Accepted,
    /// It isn't, and won't be.
    Refused(Refusal),
    /// The subscription already took it. Counts as delivered.
    Repeat,
}

/// Why a subscription refused a notification.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Refusal {
    /// The buffer is full (one-to-one only: one-to-many drops the oldest instead).
    Full,
    /// The subscription has ended, or never existed on this process.
    Ended,
    /// The delivery was addressed to another process: an earlier one at this address.
    WrongProcess,
    /// The subscription took a newer one-to-many notification from this publisher:
    /// taking this one now would break publish order.
    Stale,
    /// It arrived with no time left to live.
    Expired,
    /// The request was older than one already taken from the same publisher: a late
    /// copy. Nothing in it was taken.
    Late,
}

impl Refusal {
    /// Whether offering the same notification to the same subscription again is useless.
    pub(crate) fn is_final(self) -> bool {
        matches!(
            self,
            Refusal::Ended | Refusal::WrongProcess | Refusal::Stale
        )
    }
}

pub(crate) fn encode<T: Serialize>(value: &T) -> Vec<u8> {
    postcard::to_stdvec(value).expect("notification messages encode")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_round_trip() {
        let process = ProcessId {
            addr: "10.0.0.1:7946".parse().unwrap(),
            incarnation: 7,
        };
        let request = Request::Register {
            process,
            version: 3,
            subs: vec![WireSub {
                id: 1,
                name: "events".into(),
                filter: Filter::all().eq("a", "b").contains("c", "d").exists("e"),
            }],
        };
        let back: Request = postcard::from_bytes(&encode(&request)).unwrap();
        let Request::Register { subs, version, .. } = back else {
            panic!("a registration");
        };
        assert_eq!(version, 3);
        assert_eq!(
            subs[0].filter,
            Filter::all().eq("a", "b").contains("c", "d").exists("e")
        );
    }
}
