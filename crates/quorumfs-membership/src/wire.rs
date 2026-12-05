//! The authenticated gossip envelope.
//!
//! Foca ships no authentication, so every datagram is wrapped as
//! `postcard(Header) ‖ payload ‖ HMAC-SHA256(key, everything before the MAC)`.
//! Receivers drop a datagram with a bad MAC, another cluster or profile, a timestamp more
//! than [`MAX_SKEW_MS`] away from their own clock, or a `(sender, counter)` already seen.
//! Gossip carries no stored data, so integrity is enough; nothing is encrypted.

use std::collections::{HashSet, VecDeque};
use std::net::SocketAddr;

use bytes::Bytes;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::Profile;

type HmacSha256 = Hmac<Sha256>;

const VERSION: u8 = 1;
const MAC_LEN: usize = 32;
/// Datagrams whose timestamp is further than this from the receiver's clock are dropped.
pub(crate) const MAX_SKEW_MS: u64 = 30_000;
/// Bound on remembered `(sender, counter)` pairs; past it the oldest are forgotten.
const MAX_REPLAY_ENTRIES: usize = 1 << 20;
/// The shortest gossip key accepted.
pub(crate) const MIN_KEY_BYTES: usize = 16;

/// What a datagram carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Kind {
    /// A Foca message.
    Foca,
    /// "What is the highest incarnation you have seen for this address?"
    SeenQuery,
    /// The answer to a [`Kind::SeenQuery`].
    SeenReply,
    /// "Send me your `NodeMeta`."
    MetaRequest,
    /// A node's `NodeMeta`, sent directly.
    MetaReply,
    /// "Your profile isn't mine": the answer to gossip from another profile. Its header
    /// carries the sender's profile, and it is the one kind accepted from another profile.
    ProfileReject,
}

#[derive(Debug, Serialize, Deserialize)]
struct Header {
    version: u8,
    kind: Kind,
    cluster: [u8; 8],
    profile: u8,
    sender: SocketAddr,
    unix_ms: u64,
    counter: u64,
}

/// The payload of a [`Kind::SeenQuery`].
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct SeenQuery {
    pub(crate) addr: SocketAddr,
    pub(crate) nonce: u64,
}

/// The payload of a [`Kind::SeenReply`].
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct SeenReply {
    pub(crate) nonce: u64,
    pub(crate) incarnation: Option<u64>,
}

/// Why a datagram was dropped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reject {
    Malformed,
    BadMac,
    OtherCluster,
    /// Another profile's gossip: authentic, but not for this node.
    OtherProfile,
    Skewed,
    Replayed,
}

/// A datagram that passed every check.
#[derive(Debug)]
pub(crate) struct Opened {
    pub(crate) kind: Kind,
    pub(crate) sender: SocketAddr,
    /// The sender's profile bits: this node's own, except on a [`Kind::ProfileReject`].
    pub(crate) profile: u8,
    pub(crate) payload: Bytes,
}

/// The fixed part of every envelope: which cluster, which profile, and the key.
#[derive(Clone)]
pub(crate) struct Envelope {
    mac: HmacSha256,
    cluster: [u8; 8],
    profile: Profile,
}

/// A short, stable tag for a cluster id.
fn cluster_tag(cluster_id: &str) -> [u8; 8] {
    let digest = Sha256::new()
        .chain_update(b"quorumfs cluster id\0")
        .chain_update(cluster_id.as_bytes())
        .finalize();
    digest[..8].try_into().expect("8 bytes")
}

impl Envelope {
    pub(crate) fn new(key: &[u8], cluster_id: &str, profile: Profile) -> Self {
        Self {
            mac: HmacSha256::new_from_slice(key).expect("HMAC takes keys of any length"),
            cluster: cluster_tag(cluster_id),
            profile,
        }
    }
}

/// Seals outgoing datagrams.
pub(crate) struct Sealer {
    envelope: Envelope,
    sender: SocketAddr,
    counter: u64,
}

impl Sealer {
    /// `counter_start` should be random, so a restarted process doesn't repeat the counters
    /// its previous life used inside the replay window.
    pub(crate) fn new(envelope: Envelope, sender: SocketAddr, counter_start: u64) -> Self {
        Self {
            envelope,
            sender,
            counter: counter_start,
        }
    }

    pub(crate) fn seal(&mut self, kind: Kind, payload: &[u8], unix_ms: u64) -> Bytes {
        self.counter = self.counter.wrapping_add(1);
        let header = Header {
            version: VERSION,
            kind,
            cluster: self.envelope.cluster,
            profile: self.envelope.profile.bits(),
            sender: self.sender,
            unix_ms,
            counter: self.counter,
        };
        let mut out = postcard::to_stdvec(&header).expect("header encodes");
        out.extend_from_slice(payload);
        let tag = self
            .envelope
            .mac
            .clone()
            .chain_update(&out)
            .finalize()
            .into_bytes();
        out.extend_from_slice(&tag);
        Bytes::from(out)
    }
}

/// Checks incoming datagrams.
pub(crate) struct Opener {
    envelope: Envelope,
    seen: HashSet<(SocketAddr, u64)>,
    order: VecDeque<(u64, SocketAddr, u64)>,
}

impl Opener {
    pub(crate) fn new(envelope: Envelope) -> Self {
        Self {
            envelope,
            seen: HashSet::new(),
            order: VecDeque::new(),
        }
    }

    pub(crate) fn open(&mut self, datagram: &Bytes, now_ms: u64) -> Result<Opened, Reject> {
        if datagram.len() < MAC_LEN {
            return Err(Reject::Malformed);
        }
        let (signed, tag) = datagram.split_at(datagram.len() - MAC_LEN);
        // Check the MAC before parsing anything an attacker controls.
        self.envelope
            .mac
            .clone()
            .chain_update(signed)
            .verify_slice(tag)
            .map_err(|_| Reject::BadMac)?;
        let (header, rest): (Header, &[u8]) =
            postcard::take_from_bytes(signed).map_err(|_| Reject::Malformed)?;
        if header.version != VERSION {
            return Err(Reject::Malformed);
        }
        if header.cluster != self.envelope.cluster {
            return Err(Reject::OtherCluster);
        }
        if header.profile != self.envelope.profile.bits() && header.kind != Kind::ProfileReject {
            return Err(Reject::OtherProfile);
        }
        if header.unix_ms.abs_diff(now_ms) > MAX_SKEW_MS {
            return Err(Reject::Skewed);
        }
        self.check_replay(header.sender, header.counter, now_ms)?;
        let start = signed.len() - rest.len();
        Ok(Opened {
            kind: header.kind,
            sender: header.sender,
            profile: header.profile,
            payload: datagram.slice(start..signed.len()),
        })
    }

    fn check_replay(
        &mut self,
        sender: SocketAddr,
        counter: u64,
        now_ms: u64,
    ) -> Result<(), Reject> {
        // An entry accepted at time t has a timestamp of at most t + MAX_SKEW_MS, so a replay
        // of it fails the skew check once now > t + 2 * MAX_SKEW_MS: forget it then.
        while let Some(&(at, s, c)) = self.order.front() {
            if now_ms.saturating_sub(at) <= 2 * MAX_SKEW_MS && self.order.len() < MAX_REPLAY_ENTRIES
            {
                break;
            }
            self.order.pop_front();
            self.seen.remove(&(s, c));
        }
        if !self.seen.insert((sender, counter)) {
            return Err(Reject::Replayed);
        }
        self.order.push_back((now_ms, sender, counter));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Extension;

    const KEY: &[u8] = b"0123456789abcdef0123456789abcdef";
    const NOW: u64 = 1_800_000_000_000;

    fn addr() -> SocketAddr {
        "10.0.0.1:7946".parse().unwrap()
    }

    fn pair(key: &[u8], cluster: &str, profile: Profile) -> (Sealer, Opener) {
        let env = Envelope::new(key, cluster, profile);
        (Sealer::new(env.clone(), addr(), 42), Opener::new(env))
    }

    #[test]
    fn sealed_datagrams_open() {
        let (mut sealer, mut opener) = pair(KEY, "c", Profile::CORE);
        let d = sealer.seal(Kind::Foca, b"hello", NOW);
        let opened = opener.open(&d, NOW + 10).unwrap();
        assert_eq!(opened.kind, Kind::Foca);
        assert_eq!(opened.sender, addr());
        assert_eq!(&opened.payload[..], b"hello");
        // An empty payload works too.
        let d = sealer.seal(Kind::MetaRequest, b"", NOW);
        assert!(opener.open(&d, NOW).unwrap().payload.is_empty());
    }

    #[test]
    fn tampering_and_wrong_keys_fail_the_mac() {
        let (mut sealer, mut opener) = pair(KEY, "c", Profile::CORE);
        let d = sealer.seal(Kind::Foca, b"hello", NOW);
        let mut bad = d.to_vec();
        let mid = bad.len() / 2;
        bad[mid] ^= 1;
        assert_eq!(
            opener.open(&Bytes::from(bad), NOW).unwrap_err(),
            Reject::BadMac
        );

        let (_, mut stranger) = pair(b"another key of 32 bytes........", "c", Profile::CORE);
        assert_eq!(stranger.open(&d, NOW).unwrap_err(), Reject::BadMac);
        assert_eq!(
            opener.open(&Bytes::from_static(b"x"), NOW).unwrap_err(),
            Reject::Malformed
        );
    }

    #[test]
    fn other_clusters_and_profiles_are_dropped() {
        let (mut sealer, _) = pair(KEY, "c", Profile::CORE);
        let d = sealer.seal(Kind::Foca, b"x", NOW);
        let (_, mut other_cluster) = pair(KEY, "d", Profile::CORE);
        assert_eq!(
            other_cluster.open(&d, NOW).unwrap_err(),
            Reject::OtherCluster
        );
        let (_, mut other_profile) = pair(KEY, "c", Profile::CORE.with(Extension::Cache));
        assert_eq!(
            other_profile.open(&d, NOW).unwrap_err(),
            Reject::OtherProfile
        );
    }

    #[test]
    fn skewed_timestamps_are_dropped() {
        let (mut sealer, mut opener) = pair(KEY, "c", Profile::CORE);
        let d = sealer.seal(Kind::Foca, b"x", NOW);
        assert_eq!(
            opener.open(&d, NOW + MAX_SKEW_MS + 1).unwrap_err(),
            Reject::Skewed
        );
        assert_eq!(
            opener.open(&d, NOW - MAX_SKEW_MS - 1).unwrap_err(),
            Reject::Skewed
        );
        assert!(opener.open(&d, NOW - MAX_SKEW_MS).is_ok());
    }

    #[test]
    fn replays_are_dropped_inside_the_window() {
        let (mut sealer, mut opener) = pair(KEY, "c", Profile::CORE);
        let d = sealer.seal(Kind::Foca, b"x", NOW);
        assert!(opener.open(&d, NOW).is_ok());
        assert_eq!(opener.open(&d, NOW + 1).unwrap_err(), Reject::Replayed);
        // Long after, the replay is caught by the skew check instead, and the entry is gone.
        let later = NOW + 3 * MAX_SKEW_MS;
        assert_eq!(opener.open(&d, later).unwrap_err(), Reject::Skewed);
        // Fresh datagrams from the same sender still pass, and old entries are pruned.
        assert!(
            opener
                .open(&sealer.seal(Kind::Foca, b"y", later), later)
                .is_ok()
        );
        assert_eq!(opener.seen.len(), 1);
    }
}
