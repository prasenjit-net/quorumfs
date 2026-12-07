#!/usr/bin/env bash
# Smoke tests of the deployment kit in deploy/, against an image built as
#   docker build -f deploy/Dockerfile -t quorumfs-demo:local .
#
#   ci/deploy-smoke.sh compose   three nodes with Docker Compose: write on one node, read
#                                on another, stop a node, start it again, read again
#   ci/deploy-smoke.sh kind      the StatefulSet on a kind cluster that already exists:
#                                write, roll every pod, read the write back
set -euo pipefail

cd "$(dirname "$0")/.."

# wait_for <what> <seconds> <command...>: retry the command every second.
wait_for() {
  local what=$1 secs=$2
  shift 2
  for _ in $(seq "$secs"); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "FAIL: $what within ${secs}s" >&2
  return 1
}

# expect_value <url> <value>: GET returns the value.
expect_value() {
  local url=$1 want=$2 got
  got=$(curl -sf "$url")
  if [[ $got != "$want" ]]; then
    echo "FAIL: $url returned '$got', not '$want'" >&2
    return 1
  fi
  echo "ok: $url = $got"
}

# The Compose plugin, or the standalone docker-compose binary.
dc() {
  if docker compose version >/dev/null 2>&1; then
    docker compose -f deploy/compose.yaml "$@"
  else
    docker-compose -f deploy/compose.yaml "$@"
  fi
}

compose() {
  trap 'dc logs --no-color | tail -n 200; dc down -v' EXIT
  dc up -d --no-build
  for port in 8080 8081 8082; do
    wait_for "node on :$port ready" 90 curl -sf "localhost:$port/readyz"
  done
  echo "ok: three nodes ready"

  wait_for "write" 30 curl -sf -X PUT --data hello localhost:8080/kv/greeting
  expect_value localhost:8082/kv/greeting hello

  # A clean stop leaves the cluster; the node comes back as a new process and the
  # cluster copies the namespace to it.
  dc stop quorumfs-2
  dc logs --no-color quorumfs-2 | grep -q 'left' \
    || { echo "FAIL: quorumfs-2 didn't leave cleanly" >&2; return 1; }
  echo "ok: quorumfs-2 left"
  dc start quorumfs-2
  wait_for "quorumfs-2 back and the cluster whole" 90 curl -sf localhost:8082/readyz
  expect_value localhost:8082/kv/greeting hello
  curl -sf localhost:8080/metrics | grep -q '^quorumfs_' \
    || { echo "FAIL: no quorumfs metrics" >&2; return 1; }
  echo "ok: metrics"
}

# The certificates for the kind test; global, because the EXIT trap removes them.
certs_dir=

kind_test() {
  certs_dir=$(mktemp -d)
  local dir=$certs_dir
  trap 'kubectl get pods -o wide; kubectl logs -l app=quorumfs --tail=50 --prefix || true; rm -rf "$certs_dir"; kill %1 2>/dev/null || true' EXIT

  kind load docker-image quorumfs-demo:local
  docker run --rm --user "$(id -u)" -v "$dir:/out" quorumfs-demo:local certs /out
  kubectl create secret generic quorumfs-tls \
    --from-file=ca.crt="$dir/ca.crt" --from-file=node.crt="$dir/node.crt" \
    --from-file=node.key="$dir/node.key"
  kubectl create secret generic quorumfs-gossip --from-literal=key="$(openssl rand -base64 32)"
  kubectl apply -f deploy/kubernetes/quorumfs.yaml
  kubectl rollout status statefulset/quorumfs --timeout=5m
  echo "ok: three pods ready"

  kubectl port-forward svc/quorumfs-http 18080:8080 >/dev/null 2>&1 &
  wait_for "port-forward" 30 curl -sf localhost:18080/healthz
  wait_for "write" 60 curl -sf -X PUT --data hello localhost:18080/kv/greeting
  expect_value localhost:18080/kv/greeting hello
  kill %1

  # Every pod restarts, one at a time, each as a new process with a new IP. Readiness
  # (/readyz) holds the rollout until the cluster copied the data to the restarted pod,
  # so the namespace never loses its majority.
  kubectl rollout restart statefulset/quorumfs
  kubectl rollout status statefulset/quorumfs --timeout=10m
  echo "ok: every pod restarted"

  kubectl port-forward svc/quorumfs-http 18080:8080 >/dev/null 2>&1 &
  wait_for "port-forward after the restart" 30 curl -sf localhost:18080/healthz
  wait_for "the write survived" 60 curl -sf localhost:18080/kv/greeting
  expect_value localhost:18080/kv/greeting hello
}

case ${1:-} in
  compose) compose ;;
  kind) kind_test ;;
  *)
    echo "usage: $0 compose|kind" >&2
    exit 2
    ;;
esac
