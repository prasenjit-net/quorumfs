use sha2::{Digest, Sha256};

/// What two nodes must agree on before they exchange any message: the cluster, the profile
/// and an overlapping wire protocol version.
///
/// It is checked during the TLS handshake, as ALPN protocol ids, so a mismatched peer is
/// refused before a single request is sent: [`TransportError::Refused`](crate::TransportError).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Handshake {
    /// The cluster id.
    pub cluster_id: String,
    /// The profile's extension bits.
    pub profile: u8,
    /// Oldest wire protocol version spoken.
    pub proto_min: u16,
    /// Newest wire protocol version spoken.
    pub proto_max: u16,
}

impl Handshake {
    /// Whether a node with `self` and a node with `other` may talk.
    pub fn compatible(&self, other: &Handshake) -> bool {
        self.cluster_id == other.cluster_id
            && self.profile == other.profile
            && self.proto_min.max(other.proto_min) <= self.proto_max.min(other.proto_max)
    }

    /// The ALPN protocol ids this node accepts and offers, newest version first:
    /// `quorumfs/{version}/{profile}/{cluster tag}`.
    pub(crate) fn alpn_ids(&self) -> Vec<Vec<u8>> {
        let digest = Sha256::new()
            .chain_update(b"quorumfs cluster id\0")
            .chain_update(self.cluster_id.as_bytes())
            .finalize();
        let tag: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
        (self.proto_min..=self.proto_max)
            .rev()
            .map(|v| format!("quorumfs/{v}/{:02x}/{tag}", self.profile).into_bytes())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hs(cluster: &str, profile: u8, min: u16, max: u16) -> Handshake {
        Handshake {
            cluster_id: cluster.into(),
            profile,
            proto_min: min,
            proto_max: max,
        }
    }

    #[test]
    fn compatibility_needs_cluster_profile_and_a_common_version() {
        let a = hs("c", 1, 1, 2);
        assert!(a.compatible(&hs("c", 1, 2, 3)));
        assert!(!a.compatible(&hs("c", 1, 3, 4)));
        assert!(!a.compatible(&hs("c", 2, 1, 2)));
        assert!(!a.compatible(&hs("d", 1, 1, 2)));
    }

    #[test]
    fn alpn_ids_overlap_exactly_when_compatible() {
        let cases = [
            (hs("c", 1, 1, 2), hs("c", 1, 2, 3)),
            (hs("c", 1, 1, 2), hs("c", 1, 3, 4)),
            (hs("c", 1, 1, 1), hs("c", 4, 1, 1)),
            (hs("c", 1, 1, 1), hs("d", 1, 1, 1)),
        ];
        for (a, b) in cases {
            let overlap = a.alpn_ids().iter().any(|id| b.alpn_ids().contains(id));
            assert_eq!(overlap, a.compatible(&b), "{a:?} vs {b:?}");
        }
        assert_eq!(hs("c", 1, 1, 2).alpn_ids()[0][..13], *b"quorumfs/2/01");
    }
}
