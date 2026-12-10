# AGENTS.md

Instructions for coding agents working **on** this repository. To write code that **uses** quorumfs, read [`llms-full.txt`](llms-full.txt) instead. [`llms.txt`](llms.txt) indexes both.

quorumfs is an embeddable clustering library for Rust:

- **Core:**
  - SWIM membership via Foca;
  - a Raft control group via openraft;
  - node leases;
  - named leases with fencing tokens.
- **Optional extensions:** replicated KV namespaces, volumes, and a partitioned cache.
- **Notifications** (feature `notifications`): best-effort, per node, not part of the profile.

Everything is in memory, nodes talk over QUIC with mutual TLS, and the async API runs on tokio. The project uses Rust 2024 with MSRV 1.88. It is licensed MIT OR Apache-2.0.

## Read first

- **[`DESIGN.md`](DESIGN.md) is the source of truth.** It holds every guarantee, timing assumption, encoding, state machine and milestone. Read the sections for the area you touch before changing code. A change to behaviour, to a wire, log or snapshot encoding, or to the public API updates `DESIGN.md` in the same pull request, with a line in its **Revision history**.
- [`CONTRIBUTING.md`](CONTRIBUTING.md): ground rules and the pre-PR checks.
- [`RELEASING.md`](RELEASING.md): the release process. Release only when the maintainer asks.

## Layout

| Crate | Role | Depends on |
| --- | --- | --- |
| `quorumfs` | The published facade: `Cluster`, builder, leases, events, health, metrics sampling (`observe.rs`), guides (`docs/*.md` via `guide.rs`). The only crate users import. | everything, with extensions behind features |
| `quorumfs-membership` | Foca SWIM, `NodeId`/`ProcessId`, `NodeMeta`, `Profile`/`Extension`, `Discovery`. | transport |
| `quorumfs-transport` | QUIC (quinn and rustls) transport, `TlsConfig`, `ClusterCa` (feature `certs`), `Transport`/`DatagramSocket`/`Clock` traits. | none |
| `quorumfs-raft` | Shared openraft plumbing: in-memory log store, groups, network over `Transport`. | transport |
| `quorumfs-control` | The control group: `ControlState`, extension registry, node leases, named leases. | membership, transport, raft |
| `quorumfs-store` | Replicated namespaces: `Store` control extension, `NamespaceTree` state machine, placement, repair, snapshot sinks. Shared by KV and volumes. | control |
| `quorumfs-kv` | KV API over store namespaces. | store |
| `quorumfs-volume` | File API over store namespaces: path rules, `FileContent`, `FsEvent`. | store |
| `quorumfs-cache` | The cache: `Cache` control extension, partition table, primaries and backups, near cache. | control |
| `quorumfs-notify` | Notifications: `NotifyNode`, soft-state registrations, per-subscriber sending tasks, `Subscription` buffers, `Filter`. No control group or Raft. | membership, transport |
| `quorumfs-testkit` | **Unpublished** (`publish = false`). It provides `SimCluster`, `SimNetwork`, `SimClock`, `History` (linearizability), `TestCa` (a panicking wrapper over `ClusterCa`), `Metrics`. Simulation tests live in `crates/quorumfs-testkit/tests/`. | all |

Other places:

- `crates/quorumfs/tests/` holds real-network facade tests on localhost.
- `crates/quorumfs/examples/` holds runnable examples, each run in CI.
- `deploy/` holds the deployment kit (Dockerfile, Docker Compose, Kubernetes) for the demo node in `deploy/demo/`, an unpublished Cargo workspace of its own (in the main one, its `kv` feature would be on in every feature set). Check it with `cargo clippy --manifest-path deploy/demo/Cargo.toml --all-targets -- -D warnings`. `ci/deploy-smoke.sh compose|kind` tests it against an image built with `docker build -f deploy/Dockerfile -t quorumfs-demo:local .`.
- `compat/` is a separate Cargo workspace that tests a rolling upgrade from the last release on crates.io (`quorumfs-previous`) to this tree. Run it with `cargo test --manifest-path compat/Cargo.toml`. After each release, bump `quorumfs-previous` to it.
- `docs/diagrams/` holds the SVG diagrams used by `DESIGN.md`.
- `ci/` holds the CI scripts.

## Hard rules

1. **Extensions never depend on each other**, and the core never depends on an extension. `ci/check-deps.sh` enforces this per feature set. The store, KV, volume and cache crates each depend only on the core (and KV and volume on the store). `quorumfs-notify` depends only on membership and the transport, and nothing but the facade depends on it.
2. **Encodings are append-only.** Log entries, RPCs and snapshots use postcard, which is not self-describing.
   - Never reorder, change or remove a variant or field.
   - To change an encoding, add a new variant, and gate anything older nodes can't decode on the cluster's active protocol version (`active_proto`; see DESIGN.md "Compatibility and upgrades").
3. **Every distributed change has a simulation test** that checks invariants, not just the happy path. Typical invariants are linearizability, token order, ids never reused, and identical state at equal applied indexes.
4. **Apply is deterministic.** State machines must not read clocks, randomness or local config during apply. Determinism is checked by comparing state hashes in simulations.
5. **Pinned dependencies:** `foca =2.0.0` and `openraft =0.10.2` are pinned exactly, because the design names their traits and methods. Don't bump them casually.
6. **No `unsafe`** (`unsafe_code = "forbid"`). Public items need docs (`missing_docs` is `warn`, and CI uses `-D warnings`). Use `pub(crate)` for internals (`unreachable_pub`).
7. **Public enums and structs that may grow are `#[non_exhaustive]`.** Keep it that way.
   Only the facade's API is a semver promise: the facade pins the internal crates exactly (`=`), so they may change in any release. `semver-checks` compares the facade's API, re-exports included, with its last release. A breaking change needs the next minor version before 1.0.
8. Default features stay empty.

## Commands

Run these before pushing. CI runs them all and every job is required.

```sh
cargo fmt --all --check
# Six feature sets: core, cache, kv, volumes, notifications, all.
for f in "" quorumfs/cache quorumfs/kv quorumfs/volumes quorumfs/notifications; do
  cargo clippy --workspace --all-targets --locked --features "$f" -- -D warnings
  cargo test --workspace --locked --features "$f"
done
cargo clippy --workspace --all-targets --locked --all-features -- -D warnings
cargo test --workspace --locked --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --locked
ci/check-deps.sh                                   # crate layering per feature set
ci/check-llms.sh                                   # llms-full.txt code compiles
cargo deny check                                   # licenses, bans, sources, advisories (deny.toml)
cargo semver-checks -p quorumfs --all-features     # facade API vs the last release on crates.io
cargo llvm-cov --workspace --all-features --ignore-filename-regex 'quorumfs-testkit/' --summary-only   # line coverage
cargo publish --workspace --dry-run --locked       # packaging, as crates.io sees it
cargo test --manifest-path compat/Cargo.toml       # rolling upgrade from the last release
cargo +1.88 check --workspace --all-features --all-targets --locked   # MSRV
```

The examples are part of CI too:

```sh
cargo run -p quorumfs --example leader-job --features certs
cargo run -p quorumfs --example session-cache --features cache,certs
cargo run -p quorumfs --example config-store --features kv,certs
cargo run -p quorumfs --example three-nodes --all-features
cargo run -p quorumfs --example work-hints --features notifications,certs
cargo run -p quorumfs --example gen-certs --features certs -- <dir> [nodes]
```

To run one test: `cargo test -p quorumfs-testkit --all-features --test kv <name>`. Simulation tests are in `quorumfs-testkit`; facade tests are in `quorumfs`.

## Writing tests

- **Simulation tests** (`crates/quorumfs-testkit/tests/*.rs`):
  - Use `#[tokio::test(start_paused = true)]`, so minutes of simulated time take milliseconds.
  - Build clusters with `SimCluster::start(ClusterOptions { nodes, seed, control: Some(..), store/cache: Some(..), profile, .. })`.
  - Pass any seed a test draws its own faults from through `quorumfs_testkit::seed(n)`, as `SimCluster::start` does. The nightly workflow sets `QUORUMFS_SEED` to a random value, which varies every seed. To rerun a nightly failure, set the seed its log prints: `QUORUMFS_SEED=<n> cargo test -p quorumfs-testkit --all-features --test <file>`.
  - Inject faults with `kill`, `restart`, `pause`/`resume`, `partition`/`heal`, `SimNetwork::set_faults` and `SimClock` drift and steps.
  - Wait with `wait_until(timeout, |c| ..)`, never with fixed sleeps when a condition exists.
  - Record client ops in a `History` and check them; `tests/support/lin.rs` has the linearizability checker.
  - Keep faults within the timing assumptions the test states (clock drift at most 1%, pauses shorter than the lease margin minus drift) unless the test is about violating them.
- **Facade tests** (`crates/quorumfs/tests/*.rs`) run real QUIC on `127.0.0.1:0`:
  - Use `#[tokio::test(flavor = "multi_thread", worker_threads = 2)]` and `TestCa::new().node_tls()`.
  - They are slower; keep them few.
- **Metrics in tests:**
  - Use `quorumfs_testkit::Metrics`. Create it **before** the cluster.
  - `Metrics::capture()` is thread-local and catches every simulated node.
  - `Metrics::global()` installs the process-wide recorder, for facade nodes on their own runtimes. Call it at most once per test binary.
  - Snapshots drain the recorder, so the helper accumulates. Query it with `counter`, `gauge_max` and `histogram`.
  - In facade tests, gauges from several in-process nodes overwrite each other, so assert on counters and histograms.
- **Property tests:** `quorumfs-store/tests/model.rs` and `quorumfs-volume/tests/model.rs` check apply against a model with proptest. Commit new `*.proptest-regressions` entries.
- **Doc tests:** rustdoc examples in the facade use `no_run` (they need a cluster). Code blocks in `crates/quorumfs/docs/*.md` are compiled as rustdoc, so mark sketches `rust,ignore`.

## Gotchas we have hit

- **Store memory in tests.** A namespace replica reserves `max_bytes + max_log_bytes`, and the log is at least 16 MiB. There is also snapshot headroom. Tiny `store_memory` or `NamespaceSpec` values fail with `NotEnoughReplicas` or `InvalidSpec`. Use `spec(8 << 20)` or larger in simulations, and about 128 MiB of `store_memory` for three namespaces on a node.
- **Blocking in async code.** Never block in async code. SonarCloud flags `std::thread::sleep` in async functions. The one deliberate case (saturating a runtime in `tests/runtime.rs`) carries `// NOSONAR` with a comment explaining why.
- **Float comparisons.** Compare floats with a tolerance, not `assert_eq!`.
- **openraft 0.10 metrics.** `Raft::metrics()` returns openraft's own watch receiver: read it with `borrow_watched()`, not tokio's `borrow()`.
- **Dependency API changes.** Recent bumps changed APIs:
  - `rcgen 0.14`: `CertifiedIssuer::self_signed`, `params.signed_by(&key, &issuer)`, and the `signing_key` field.
  - `hmac 0.13`: import `KeyInit`.

  Read the changelog before bumping.
- **Metric names and labels** are part of the documented API (`crates/quorumfs/docs/metrics.md`). Label values must stay bounded: never put namespace names or keys in labels.
- **Feature flags.** `k8s` and `mdns` are reserved and empty: discovery for them is not implemented yet.
- **Examples are for users to copy.** They use the public `quorumfs::ClusterCa` (feature `certs`), never the unpublished testkit; each example's `required-features` includes `certs`.
- **Exiting a test.** A facade node dropped without `leave()` looks like a crash to its peers. Tests that check clean shutdown must call `leave()` or `leave_with`.

## Docs to keep in sync

When you change the public API, update in the same PR:

- the rustdoc;
- `DESIGN.md` (and its revision history);
- `README.md` if the quick start or status changes;
- `crates/quorumfs/docs/*.md` if a guide's content changes;
- `CHANGELOG.md` under **Unreleased**, for anything users notice;
- `llms-full.txt`, with the signature, default or error. `ci/check-llms.sh` compiles its code blocks.
- `llms.txt` when you add a doc, guide or example.

## Git and pull requests

- `main` is protected. Every change lands through a pull request, with all required CI checks passing and the branch up to date with `main`. This applies to admins too. Never push to `main`; never force-push to someone else's branch (Dependabot's included). If a Dependabot PR needs changes, open a replacement PR from a new branch.
- Required checks:
  - rustfmt;
  - clippy + test for core, cache, kv, volumes, notifications and all;
  - dependency layering;
  - rustdoc;
  - package;
  - MSRV (1.88);
  - cargo-deny.

  CI also runs `semver-checks` and `coverage`, which aren't required, and SonarCloud reports on PRs. The daily Audit workflow checks RustSec advisories.
- Keep a PR to one logical change. The description says what changed, why, and how it was tested.
- The maintainer merges PRs.

## Releases

Releases use cargo-release with one shared workspace version. See [`RELEASING.md`](RELEASING.md) for the steps.

1. On a `release/X.Y.Z` branch, run `cargo release X.Y.Z --no-tag --execute`.
2. Open a PR and get it merged.
3. On `main`, run `cargo release tag --execute`, then `git push origin vX.Y.Z`.

The Release workflow publishes every crate except `quorumfs-testkit` to crates.io in dependency order, skips any already published, and creates the GitHub release. crates.io limits new crate names to a burst of 5, then 1 per 10 minutes. If the workflow fails on a 429, rerun the failed job later.
