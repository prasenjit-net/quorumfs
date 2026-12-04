//! The key-to-partition hash. Part of the protocol: every node and every version must map
//! keys the same way, so the function and its seed never change.

use xxhash_rust::xxh3::xxh3_64_with_seed;

/// The seed of the partition hash: "quorumfs" in ASCII.
pub const PARTITION_SEED: u64 = 0x7175_6f72_756d_6673;

/// The partition a key belongs to: `xxh3_64(key, PARTITION_SEED) mod partitions`.
pub fn partition_of(key: &[u8], partitions: u32) -> u32 {
    assert!(partitions > 0, "a cache has at least one partition");
    // The remainder is below `partitions`, which is a u32.
    (xxh3_64_with_seed(key, PARTITION_SEED) % u64::from(partitions)) as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pinned vectors: if these change, keys move between partitions and every running
    /// cluster breaks.
    #[test]
    fn the_partition_hash_is_pinned() {
        let cases: [(&[u8], u64); 4] = [
            (b"", 0xe7cd_e817_2c18_4ef8),
            (b"a", 0x2d3a_8384_8c99_eb50),
            (b"session/42", 0xd3b7_2d8e_9ed4_fc29),
            (&[0xff; 64], 0xd425_2780_9b1b_2bd0),
        ];
        for (key, hash) in cases {
            assert_eq!(
                xxh3_64_with_seed(key, PARTITION_SEED),
                hash,
                "{key:?}: {:#x}",
                xxh3_64_with_seed(key, PARTITION_SEED)
            );
            assert_eq!(partition_of(key, 256), (hash % 256) as u32);
        }
    }

    #[test]
    fn keys_spread_over_partitions() {
        let mut counts = [0u32; 16];
        for i in 0..16_000u32 {
            counts[partition_of(&i.to_be_bytes(), 16) as usize] += 1;
        }
        assert!(
            counts.iter().all(|&c| (800..1200).contains(&c)),
            "{counts:?}"
        );
    }
}
