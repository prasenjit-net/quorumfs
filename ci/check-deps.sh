#!/usr/bin/env bash
# Build checks from DESIGN.md (Testing strategy): each feature set of the facade pulls in
# exactly the crates it should, and extension crates never depend on each other.
set -euo pipefail

failed=0

# deps <cargo tree args...>: print the normal (non-dev, non-build) dependency names.
deps() {
  cargo tree --locked -e normal --prefix none --format '{p}' "$@" | awk '{print $1}' | sort -u
}

# check <label> "<required crates>" "<forbidden crates>" <cargo tree args...>
check() {
  local label=$1 required=$2 forbidden=$3
  shift 3
  local tree ok=1
  tree=$(deps "$@")
  for crate in $required; do
    if ! grep -qx "$crate" <<<"$tree"; then
      echo "FAIL [$label] missing $crate"
      ok=0
    fi
  done
  for crate in $forbidden; do
    if grep -qx "$crate" <<<"$tree"; then
      echo "FAIL [$label] must not depend on $crate"
      ok=0
    fi
  done
  if [[ $ok == 1 ]]; then echo "ok   [$label]"; else failed=1; fi
}

extensions="quorumfs-store quorumfs-kv quorumfs-volume quorumfs-cache imbl xxhash-rust"
# Notifications use membership and the transport only: no control group, no Raft.
control="quorumfs-control quorumfs-raft openraft"

# Facade, per feature set.
check "core"    "quorumfs-control quorumfs-raft quorumfs-membership quorumfs-transport" \
                "$extensions quorumfs-notify" -p quorumfs
check "cache"   "quorumfs-cache" \
                "quorumfs-store quorumfs-kv quorumfs-volume imbl" -p quorumfs --features cache
check "kv"      "quorumfs-store quorumfs-kv imbl" \
                "quorumfs-volume quorumfs-cache xxhash-rust" -p quorumfs --features kv
check "volumes" "quorumfs-store quorumfs-volume" \
                "quorumfs-kv quorumfs-cache xxhash-rust" -p quorumfs --features volumes
check "notifications" "quorumfs-notify" \
                "$extensions" -p quorumfs --features notifications

# Extension crates on their own: they depend on the core, never on each other.
check "crate quorumfs-cache"  "quorumfs-control" "quorumfs-store quorumfs-kv quorumfs-volume" -p quorumfs-cache
check "crate quorumfs-kv"     "quorumfs-store"   "quorumfs-volume quorumfs-cache"              -p quorumfs-kv
check "crate quorumfs-volume" "quorumfs-store"   "quorumfs-kv quorumfs-cache"                  -p quorumfs-volume
check "crate quorumfs-store"  "quorumfs-control" "quorumfs-kv quorumfs-volume quorumfs-cache"  -p quorumfs-store
check "crate quorumfs-notify" "quorumfs-membership quorumfs-transport" "$extensions $control" -p quorumfs-notify

# The core never depends on an extension, nor on notifications.
for core in quorumfs-control quorumfs-raft quorumfs-membership quorumfs-transport; do
  check "crate $core" "" "$extensions quorumfs-notify" -p "$core"
done

exit $failed
