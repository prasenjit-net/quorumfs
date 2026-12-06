//! Varying the simulations' seeds from outside, for runs that hunt rare bugs.

use std::sync::Once;

use crate::rng::SplitMix64;

/// The environment variable that varies every simulation's seed: a `u64`. Unset, tests
/// use their fixed seeds. The nightly workflow sets a random one per run and prints it,
/// so a failure can be rerun with the same value.
pub const SEED_VAR: &str = "QUORUMFS_SEED";

/// The seed to use in place of `fixed`: `fixed` itself, or, with [`SEED_VAR`] set, `fixed`
/// mixed with its value. Distinct fixed seeds stay distinct either way.
///
/// [`SimCluster::start`](crate::SimCluster::start) applies this to its seed; a test that
/// draws its own faults passes its seed through it too.
///
/// # Panics
///
/// If [`SEED_VAR`] is set to something other than a `u64`.
pub fn seed(fixed: u64) -> u64 {
    let Ok(value) = std::env::var(SEED_VAR) else {
        return fixed;
    };
    let run: u64 = value
        .trim()
        .parse()
        .unwrap_or_else(|_| panic!("{SEED_VAR} must be a u64, not {value:?}"));
    static ANNOUNCE: Once = Once::new();
    // Captured by the test harness, and shown with a failure.
    ANNOUNCE.call_once(|| eprintln!("{SEED_VAR}={run}: simulation seeds are mixed with it"));
    SplitMix64::new(fixed ^ SplitMix64::new(run).next_u64()).next_u64()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixing_keeps_fixed_seeds_apart() {
        let mixed: std::collections::HashSet<u64> = (0..1000)
            .map(|fixed| SplitMix64::new(fixed ^ SplitMix64::new(42).next_u64()).next_u64())
            .collect();
        assert_eq!(mixed.len(), 1000);
    }
}
