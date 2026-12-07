# Deploying quorumfs

quorumfs is a library, so a deployment is your app with quorumfs inside it. This
directory shows the moving parts with a small demo app, `quorumfs-demo`
([`deploy/demo`](demo)): a node with an HTTP API over one
replicated KV namespace. Copy what fits into your own app's image and manifests.

| File | What it is |
| --- | --- |
| [`demo/`](demo) | The demo app's source: a Cargo workspace of its own, so its features don't leak into the main workspace's feature sets. |
| [`Dockerfile`](Dockerfile) | Builds `quorumfs-demo` into a distroless image that runs as a non-root user. |
| [`compose.yaml`](compose.yaml) | Three nodes on one Docker network. |
| [`kubernetes/quorumfs.yaml`](kubernetes/quorumfs.yaml) | A three-pod StatefulSet, a headless service for discovery, an HTTP service and a PodDisruptionBudget. |

CI builds the image and runs both setups ([`ci/deploy-smoke.sh`](../ci/deploy-smoke.sh)):
- **Compose:** a write on one node reads back from another, and a node stops cleanly and comes back.
- **Kubernetes (kind):** a write survives a rolling restart of every pod.

## The demo app

| Endpoint | Answer |
| --- | --- |
| `GET /healthz` | 200 when the node holds its node lease, else 503. The body is the node's health as JSON. |
| `GET /readyz` | 200 when, besides, nothing in the cluster is under-replicated. |
| `GET /metrics` | Every quorumfs metric in the Prometheus text format. The names are in the [metrics guide](https://docs.rs/quorumfs/latest/quorumfs/guide/metrics/index.html). |
| `GET /kv/{key}`, `PUT /kv/{key}` | Read and write the KV namespace `demo`, from any node. It's created on the first request, once `QUORUMFS_REPLICAS` nodes run. |

`quorumfs-demo certs <dir>` writes `ca.crt`, `node.crt` and `node.key`. Every node
shares this one certificate, which is enough because nodes check each other's
certificates against the cluster CA and one shared name. The CA's key isn't kept: to
issue more certificates later, or one per node, use the `gen-certs` example (see the
top-level README).

On SIGTERM a node leaves the cluster, handing its replicas to other nodes. If no node can
take them, as when a three-node cluster restarts a pod, it leaves anyway: the cluster
runs one copy short until the pod is back.

### Settings

Every setting is an environment variable, so one image serves every node.

| Variable | Default | Meaning |
| --- | --- | --- |
| `QUORUMFS_GOSSIP_KEY` | required | Gossip HMAC key, at least 16 bytes, the same on every node. |
| `QUORUMFS_CLUSTER_ID` | `quorumfs-demo` | Nodes with another cluster id ignore each other. |
| `QUORUMFS_TLS_DIR` | `/etc/quorumfs/tls` | Holds `ca.crt`, `node.crt` and `node.key`. |
| `QUORUMFS_SEEDS` | none | A DNS name that resolves to every node: a headless service, or a compose network alias. |
| `QUORUMFS_BOOTSTRAP` | `auto` | `auto` bootstraps on the host whose name ends in `-0`. `true` or `false` overrides that. Bootstrap rejoins a running cluster rather than start a second one. |
| `QUORUMFS_ADVERTISE_IP` | the host name's address | The IP peers reach this node at. On Kubernetes, the pod IP. |
| `QUORUMFS_GOSSIP_PORT`, `QUORUMFS_DATA_PORT` | `7946`, `7947` | UDP ports, both bound on every interface. |
| `QUORUMFS_HTTP` | `0.0.0.0:8080` | The HTTP API's address. |
| `QUORUMFS_ZONE` | the host name | Replicas spread across distinct zones. |
| `QUORUMFS_STORE_MEMORY` | `256Mi` | Memory for namespace replicas. Accepts the suffixes `Ki`, `Mi` and `Gi`. |
| `QUORUMFS_REPLICAS` | `3` | Copies of the `demo` namespace. |
| `QUORUMFS_LEAVE_TIMEOUT_SECS` | `60` | How long leaving on SIGTERM may take. |
| `RUST_LOG` | `info` | Log filter. |

## Docker Compose

From the repository root:

```sh
docker compose -f deploy/compose.yaml up --build -d
curl -X PUT --data hello localhost:8080/kv/greeting
curl localhost:8082/kv/greeting            # hello, from another node
curl localhost:8081/healthz
docker compose -f deploy/compose.yaml down -v
```

The `certs` service writes the certificates into a volume once; the nodes mount it
read-only. Each node answers to the network alias `quorumfs`, which every node uses as
its seed name. The gossip key is written in `compose.yaml` for the demo only.

## Kubernetes

The manifest expects the image `quorumfs-demo:local` and two secrets.

To try it on [kind](https://kind.sigs.k8s.io/), from the repository root:

```sh
kind create cluster
docker build -f deploy/Dockerfile -t quorumfs-demo:local .
kind load docker-image quorumfs-demo:local

mkdir -p /tmp/quorumfs-tls
docker run --rm --user "$(id -u)" -v /tmp/quorumfs-tls:/out quorumfs-demo:local certs /out
kubectl create secret generic quorumfs-tls \
  --from-file=/tmp/quorumfs-tls/ca.crt --from-file=/tmp/quorumfs-tls/node.crt \
  --from-file=/tmp/quorumfs-tls/node.key
kubectl create secret generic quorumfs-gossip --from-literal=key="$(openssl rand -base64 32)"

kubectl apply -f deploy/kubernetes/quorumfs.yaml
kubectl rollout status statefulset/quorumfs

kubectl port-forward svc/quorumfs-http 8080:8080 &
curl -X PUT --data hello localhost:8080/kv/greeting
curl localhost:8080/kv/greeting
```

On a real cluster, push the image to your registry and set `image:` to it.

### How the manifest fits quorumfs

- **Discovery:** the headless service `quorumfs` is every node's seed name. It sets
  `publishNotReadyAddresses: true`, because a node becomes ready only after it has
  joined, and it can't join if its peers can't find it.
- **Identity:** each pod advertises its pod IP (`status.podIP`). A restarted pod gets a
  new IP and comes back as a new process. The cluster gives it the replicas of the
  process it replaces, copying the data from the other replicas.
- **Readiness gates rollouts:** the readiness probe is `/readyz`, which waits until
  nothing is under-replicated. A rolling update therefore restarts the next pod only
  after the last one holds its copies again.

  This matters because data lives in memory. Restarting a second replica holder before
  the first has its copy back would leave the namespace without a majority.

  While a repair runs, every pod reads not-ready. So the HTTP service also sets
  `publishNotReadyAddresses: true`, to keep the API reachable.
- **Liveness** checks only that the HTTP port answers. A node that lost its node lease is
  alive and getting it back, and restarting it would only make things worse.
- **Shutdown:** `terminationGracePeriodSeconds` (90) is longer than the leave timeout
  (60), so a stopping pod has time to hand off.
- **Disruptions:** the PodDisruptionBudget lets node drains take one pod at a time.
- **Zones:** each pod is its own zone by default. To spread replicas across real zones,
  set `QUORUMFS_ZONE` per pod, for example from a label that an admission webhook or
  your node pools provide.

### Limits of this setup

- **Everything is in memory.** Losing a majority of a namespace's replicas at once, such
  as a whole-cluster restart, loses its data. For that case, configure a snapshot sink
  (see [Durability](../README.md#durability-in-one-paragraph)); the demo has none.
- **Scaling down below `QUORUMFS_REPLICAS` pods** leaves namespaces under-replicated, so
  `/readyz` fails everywhere. Keep at least as many pods as replicas, and preferably one
  more, so a leaving pod can hand its replicas off.
- **The image builds from source.** A real app builds its own image with quorumfs as a
  dependency.
