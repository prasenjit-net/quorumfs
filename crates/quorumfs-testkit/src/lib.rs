//! Test support for quorumfs: a simulated cluster and network, controllable clocks with
//! drift and pauses, fault injection and history checkers.

// Dependencies this crate builds on; they gain real uses in later milestones.
use quorumfs_transport as _;
