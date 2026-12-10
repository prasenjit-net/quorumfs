#!/usr/bin/env bash
# Run the simulation and model tests over and over, each round with a random
# QUORUMFS_SEED, for <minutes> (default 45). Stops at the first failing round and prints
# its seed and the command that reruns it. The nightly workflow runs this.
#
#   ci/random-seeds.sh [minutes]
set -euo pipefail

minutes=${1:-45}
if ! [[ $minutes =~ ^[0-9]+$ ]]; then
  echo "minutes must be a whole number, not '$minutes'" >&2
  exit 2
fi
tests=(-p quorumfs-testkit -p quorumfs-store -p quorumfs-volume -p quorumfs-notify)
summary=${GITHUB_STEP_SUMMARY:-/dev/null}
log=$(mktemp)
trap 'rm -f "$log"' EXIT

cargo test --locked --all-features "${tests[@]}" --no-run

deadline=$(($(date +%s) + minutes * 60))
rounds=0
while (($(date +%s) < deadline)); do
  seed=$(od -An -N8 -tu8 /dev/urandom | tr -d ' ')
  if ! QUORUMFS_SEED=$seed cargo test --locked --all-features "${tests[@]}" >"$log" 2>&1; then
    rerun="QUORUMFS_SEED=$seed cargo test --all-features ${tests[*]}"
    failed=$(grep -E '^---- .* stdout ----$' "$log" | sed -E 's/^---- (.*) stdout ----$/\1/' || true)
    cat "$log"
    echo "::error::round $((rounds + 1)) failed with QUORUMFS_SEED=$seed"
    {
      echo "## Failed with QUORUMFS_SEED=$seed"
      echo
      echo "After $rounds passing rounds. Failing tests:"
      echo
      echo '```'
      echo "${failed:-(see the log)}"
      echo '```'
      echo
      echo "Rerun: \`$rerun\`"
    } >>"$summary"
    exit 1
  fi
  rounds=$((rounds + 1))
  echo "round $rounds passed (QUORUMFS_SEED=$seed)"
done

echo "## $rounds rounds passed, each with a random QUORUMFS_SEED" >>"$summary"
