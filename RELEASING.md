# Releasing quorumfs

Every published crate shares one version, set in `[workspace.package]` in the root
`Cargo.toml`. [cargo-release](https://github.com/crate-ci/cargo-release) bumps it, dates the
changelog and makes the tag. `release.toml` holds its settings. `quorumfs-testkit` is never
published.

`main` is protected, so a release has two steps:

1. The release commit lands on `main` through a pull request, like any other change.
2. Pushing the `v<version>` tag on `main` starts the
   [Release workflow](.github/workflows/release.yml). It checks the tag, publishes every
   crate to crates.io in dependency order, and makes a GitHub release with that version's
   changelog section as notes.

cargo-release never publishes or pushes from your machine (`publish = false`,
`push = false`).

## One-time setup

- Install cargo-release: `cargo install cargo-release --locked`.
- Make a crates.io API token with the `publish-new` and `publish-update` scopes, and
  store it as the repository secret `CARGO_REGISTRY_TOKEN`:
  `gh secret set CARGO_REGISTRY_TOKEN`.
- After the first release, you can switch to crates.io
  [trusted publishing](https://crates.io/docs/trusted-publishing) for each crate and
  delete the token. Trusted publishing only works for crates that already exist.

## Making a release

Each command without `--execute` is a dry run: it prints what it would change.

1. **Choose the version.** Read the `Unreleased` section of `CHANGELOG.md`. Before 1.0, a
   breaking change bumps the minor version (`0.1.x` to `0.2.0`), and anything else bumps
   the patch. CI's `semver-checks` job says whether the facade's API broke since the last
   release; locally, `cargo semver-checks -p quorumfs --all-features --release-type patch`
   passes only if a patch release is enough. The internal crates are pinned exactly by the
   facade, so their changes never decide the version.

2. **Make the release commit on a release branch.** Branch names must match `release/*`.

   ```sh
   git switch main && git pull
   git switch -c release/0.2.0
   cargo release 0.2.0 --no-tag             # dry run: review the version bumps and changelog
   cargo release 0.2.0 --no-tag --execute   # bumps, dates the changelog, commits "Release 0.2.0"
   ```

   The version can also be a level: `patch`, `minor` or `major`. For the very first
   release, the workspace is already at `0.1.0`; `cargo release 0.1.0 --no-tag --execute`
   only dates the changelog and commits.

   `--no-tag` matters: the tag belongs on the merged commit on `main` (step 4), not on
   this branch.

   Also update anything else that names the version, such as the README's status note and
   quick-start dependency, in the same branch.

3. **Open a pull request and merge it** once CI passes. CI's `package` job builds every
   crate as crates.io will see it.

   ```sh
   git push -u origin release/0.2.0
   gh pr create --title "Release 0.2.0" --body "Release 0.2.0. See CHANGELOG.md."
   ```

4. **Tag the merged commit on `main`** and push the tag.

   ```sh
   git switch main && git pull
   cargo release tag --execute     # creates the annotated tag v0.2.0
   git push origin v0.2.0
   ```

5. **Watch the Release workflow**: `gh run watch`. When it finishes, the crates are on
   crates.io, docs.rs builds the documentation, and the GitHub release exists.

6. **Point the upgrade test at the new release**, in a pull request: set
   `quorumfs-previous` in `compat/Cargo.toml` to `=<version>` and run
   `cargo test --manifest-path compat/Cargo.toml`, which updates `compat/Cargo.lock`.
   From then on, CI tests upgrades from this release.

## If something goes wrong

- **The workflow failed before publishing** (the tag doesn't match the version, isn't on
  `main`, or the changelog has no section for it): delete the tag
  (`git push origin :refs/tags/v0.2.0 && git tag -d v0.2.0`), fix the cause through a pull
  request, and tag again.
- **Publishing failed partway:** re-run the workflow. Crates already on crates.io at this
  version are skipped.
- **A bad version was published:** crates.io versions can't be replaced or deleted. Yank it
  (`cargo yank --version 0.2.0 <crate>` for each crate) and release a fixed patch version.
