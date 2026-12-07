# Contributing to quorumfs

Thanks for your interest! quorumfs is pre-release, so the design still moves. Please
open an issue before starting anything large, so we can agree on the approach first.

## Ground rules

- **`DESIGN.md` is the source of truth.** A change to behaviour, a wire or log encoding, or
  the public API updates `DESIGN.md` in the same pull request, with a line in its revision
  history.
- **Encodings are append-only.** Log entries, RPCs and snapshots use postcard, which isn't
  self-describing. Never change an existing variant or field. Add a new variant, and gate
  anything older nodes can't handle on the cluster's active protocol version (see
  "Compatibility and upgrades" in `DESIGN.md`).
- **Extensions never depend on each other.** `ci/check-deps.sh` enforces the crate layering.
- **Every distributed change has a simulation test.** `quorumfs-testkit` runs whole
  clusters under paused time with crashes, pauses and partitions. Tests should check
  invariants, such as linearizability or ids never reused, not only the happy path.

## Before you open a pull request

CI runs all of these; running them locally first saves a round trip.

```sh
cargo fmt --all --check
for f in "" quorumfs/cache quorumfs/kv quorumfs/volumes; do
  cargo clippy --workspace --all-targets --features "$f" -- -D warnings
  cargo test --workspace --features "$f"
done
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
ci/check-deps.sh
cargo deny check                    # licenses, bans, sources, advisories (deny.toml)
cargo semver-checks -p quorumfs --all-features   # facade API vs the last release
cargo llvm-cov --workspace --all-features --ignore-filename-regex 'quorumfs-testkit/' --summary-only   # coverage
ci/check-llms.sh                    # the code in llms-full.txt compiles
cargo test --manifest-path compat/Cargo.toml   # rolling upgrade from the last release
cargo +1.88 check --workspace --all-features --all-targets --locked   # MSRV
```

## Pull requests

- Keep each pull request to one logical change. Describe what changed and why, and how you
  tested it.
- Add a line under **Unreleased** in `CHANGELOG.md` for any change users will notice.
- A public API change also updates `llms-full.txt`, the reference for coding agents.
- `main` is protected: changes land through pull requests once every CI job passes.
- Releases are cut by the maintainer: see [RELEASING.md](RELEASING.md).
- By contributing, you agree that your contributions are dual licensed under MIT or
  Apache-2.0, as described in the README.
