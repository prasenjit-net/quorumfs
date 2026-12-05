## What and why

<!-- What changed, and why. Link the issue it addresses, if any. -->

## How it was tested

<!-- Unit, simulation (quorumfs-testkit) or facade tests added or run. -->

## Checklist

- [ ] `DESIGN.md` updated (with a revision-history line) if behaviour, an encoding or the public API changed
- [ ] New wire, log or snapshot encodings are append-only, and gated on the active protocol version where older nodes can't handle them
- [ ] Simulation tests cover new distributed behaviour
- [ ] A line under **Unreleased** in `CHANGELOG.md` if users will notice the change
