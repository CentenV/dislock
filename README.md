# dislock

A distributed lock store replicated with **Raft**. The nodes talk to each other over **REST** (HTTP/JSON) rather
than an RPC framework. Requests are traced end to end with **OpenTelemetry**.

Built on Quarkus 4 / Java 25. Locks use the format of the sample files in this repository
(`sample_*.yaml`), and those files can be sent to the API unchanged.

## Lock model

```yaml
kind: singleSimple            # a binary lock
lock:
  key: STORE_ITEM2_LOCK
  status: false               # true = locked; optional, default false
```

```yaml
kind: pool                    # a lock held by a set of holders
lock:
  key: ROLLARCOASTER_A
  pool:                       # current holders (UUIDs), in acquisition order
    - "1022d5df-a9fa-4707-927e-8cec2014b339"
  capacity: 3                 # optional: maximum holders (counting semaphore); unbounded if absent
```

Semantics:

- All locks are **manual**: only API calls change them. A `triggers` list, like the one in the sample files, is
  accepted and ignored.
- **singleSimple**: `lock` succeeds only if the lock is unlocked, and `unlock` only if it is locked. Otherwise the
  answer is 409, so the lock is mutually exclusive.
- **pool**: joining adds a holder UUID (generated, or chosen by the client) and is refused with `POOL_EXHAUSTED` at
  `capacity`. Leaving removes it. Joining twice with the same UUID is a no-op.
- Every change gets a **revision**: the Raft log index of the change. Revisions only grow, so the revision returned
  by `lock`/`join` is a **fencing token** to pass to the resource you protect. The revision is also the `ETag`.

Responses use the same layout plus output-only fields (`revision`, and `holder` after a join). A fetched document can be edited and `PUT` back as-is.

## API

| Method & path | Purpose |
|---|---|
| `GET /locks[?kind=pool\|singleSimple][&stale=true]` | list locks |
| `POST /locks` | create from a document (409 `LOCK_EXISTS` if the key is taken) |
| `GET /locks/{key}[?stale=true]` | read |
| `PUT /locks/{key}` | create (201) or replace (200); honours `If-Match: "<rev>"`, `If-Match: *`, `If-None-Match: *` |
| `DELETE /locks/{key}` | delete (204); honours `If-Match` |
| `POST /locks/{key}/lock` / `POST /locks/{key}/unlock` | singleSimple lock / unlock; unlock honours `If-Match: "<rev>"`, so you only release the lock you took |
| `GET /locks/{key}/pool` | pool holders |
| `POST /locks/{key}/pool` | join with a generated UUID (201, `Location` names the holder) |
| `PUT /locks/{key}/pool/{uuid}` / `DELETE /locks/{key}/pool/{uuid}` | join as / leave |
| `GET /raft/status` | node role, term, leader, commit/applied indexes, follower progress |

- Lock documents are limited to 64 KiB (413).
- Request bodies may be YAML (`application/yaml`, the sample format) or JSON. Responses follow `Accept`, with JSON
  as the default.
- Errors are `{"error": "<CODE>", "message": "..."}`. Typical statuses: 400 invalid document, 404, 409 conflict,
  412 precondition failed, 422 idempotency key reuse, and 503 (with `Retry-After`) when no leader is available or
  the outcome could not be confirmed.
- **Retries**: send `Idempotency-Key: <unique>` on writes, with a new key (a UUID) for each operation and the same key when you retry it. Keys are shared by all clients: two workers sending the same key for the same request both get the first one's result, so never derive the key from a job or worker name. If the response is lost, for example because the leader
  crashed, a retry with the same key returns the original result. Without the key, a retried `lock` would answer
  `ALREADY_LOCKED` for your own lock. A replayed answer for a pool lock has no `pool` list (the holder and revision are there). The remembered results are part of the replicated state, so a new leader
  knows them as well.
- **Any node can be called.** Followers forward writes and linearizable reads to the leader (or answer
  `307 Temporary Redirect` with `dislock.client.follower-mode=redirect`). Reads are linearizable by default (Raft
  ReadIndex). `?stale=true` reads the local replica, which is faster but may lag behind.

```shell
curl -X POST localhost:8081/locks -H 'Content-Type: application/yaml' --data-binary @sample_singleSimple_lock_2.yaml
curl -X POST localhost:8082/locks/STORE_ITEM2_LOCK/lock -H "Idempotency-Key: $(uuidgen)"   # any node works
curl localhost:8083/locks/STORE_ITEM2_LOCK -H 'Accept: application/yaml'
curl -X POST localhost:8081/locks -H 'Content-Type: application/yaml' --data-binary @sample_pool_lock_1.yaml
curl -X POST localhost:8081/locks/ROLLARCOASTER_A/pool                                 # join; returns "holder"
```

## Raft over REST

| Raft RPC | REST resource |
|---|---|
| RequestVote / PreVote | `POST /raft/votes` |
| AppendEntries (heartbeat if empty) | `POST /raft/entries` |
| InstallSnapshot | `PUT /raft/snapshot` |

A rejected vote or a failed log-consistency check is a normal `200` Raft answer, not an HTTP error. Peers call each
other with the JDK HTTP client. If `dislock.raft.secret` is set on all nodes, the three endpoints require it in
`X-Dislock-Cluster-Secret`. Both demos set it: `demo.sh` creates the Kubernetes Secret
`dislock-raft`, and `demo-compose.sh` writes a random one to `.env`.

Implemented (`dev.centen.dislock.raft`, independent of Quarkus):

- Leader election with randomized timeouts, **pre-vote** and leader stickiness, so a reconnecting node doesn't
  depose a healthy leader.
- **Check-quorum**: a leader cut off from the majority steps down.
- Log replication with per-follower replicators and term-based fast backtracking on conflicts.
- Commitment only of current-term entries counted on a majority, with a **no-op entry** at the start of each term.
- **ReadIndex** linearizable reads, which confirm leadership with one heartbeat round and need no log write.
- **Log compaction**: snapshots every `snapshot-threshold` applied entries, and `InstallSnapshot` for followers that
  fall behind.
- Durable storage (`raft-meta.json`, a CRC-checked `raft-log.jsonl`, and `raft-snapshot.json`). Every write is
  fsynced before it is acknowledged. A torn last record is repaired at startup, but corruption anywhere else stops
  the node. A failed write stops the process, so that another node takes over. A lock file prevents two processes from sharing a data directory.

Not implemented: cluster membership changes (members are static, set by `dislock.cluster`) and leadership transfer.

The lock store (`dev.centen.dislock.lock`) is the replicated state machine. Everything non-deterministic is decided
by the leader and written into the command, such as generated UUIDs, so replicas never diverge.

## OpenTelemetry

Traces are exported with OTLP over HTTP (`quarkus.otel.exporter.otlp.endpoint`, default `http://localhost:4318`). Each node
reports `service.instance.id=<node-id>`. A write sent to a follower produces one trace:

```
POST /locks/{key}/lock                 server span on the follower (automatic)
└─ dislock.forward                     client span; traceparent is propagated to the leader
   └─ POST /locks/{key}/lock           server span on the leader (automatic)
      └─ raft.propose                  leader: from append until applied (event "raft.committed")
         ├─ raft.replicate             each follower persisting the entry
         └─ raft.apply                 each node applying it
```

This works because the leader stores the request's W3C trace context in the log entry itself, so followers attach
their work to the client's trace. Other spans:

- `raft.read_index` for linearizable reads.
- `raft.election` with a `raft.request_vote` child per peer, and `raft.install_snapshot`.

Peer-to-peer HTTP requests on `/raft/*` are excluded from server tracing (`quarkus.otel.traces.suppress-application-uris`).
This keeps heartbeats from flooding the backend.

Server spans carry `lock.operation`, `lock.key`, `lock.outcome` and `lock.revision`. Metrics:

- `dislock.lock.operations` (by operation and outcome)
- `dislock.raft.command.duration` (propose → apply on the leader)
- `dislock.raft.elections` (by outcome)
- Gauges `dislock.raft.term`, `dislock.raft.commit_index`, `dislock.raft.last_applied` and `dislock.raft.leader`
- Quarkus' HTTP server metrics

Log lines include `traceId`/`spanId`.

## Running

The demo runs on a **multi-node minikube cluster** (profile `dislock`, 3 Kubernetes nodes by default), with one Raft
member per Kubernetes node. `demo.sh` in the project root does everything:

```shell
./demo.sh up                    # start minikube (3 nodes), build the image on every node, install everything; prints the URLs
./demo.sh watch                 # live role/term/commit view of the three nodes, with the Kubernetes node each runs on
./demo.sh seed                  # create the sample locks (sent to a follower)
./demo.sh lock                  # lock STORE_ITEM2_LOCK via a follower, then find the trace in Jaeger
./demo.sh kill-leader           # crash the leader pod; Kubernetes restarts it and it catches up
./demo.sh kill-node             # power off the Kubernetes node hosting the leader (worker nodes only)
./demo.sh restore-nodes         # bring stopped nodes back; the member rejoins from its volume
./demo.sh reset                 # wipe the Raft data: fresh cluster, term 1
./demo.sh down                  # delete the minikube cluster
```

Node count, CPUs and memory per node, and extra `minikube start` flags are set with `MINIKUBE_NODES`, `MINIKUBE_CPUS`,
`MINIKUBE_MEMORY` and `MINIKUBE_ARGS` (see `./demo.sh help`).

`k8s/` deploys the cluster as a StatefulSet (`dislock-0..2`) next to Jaeger v2, which receives the nodes' OTLP traces
and metrics, plus a trimmed kube-prometheus-stack (Prometheus, Grafana and a dislock dashboard). The pods prefer
separate Kubernetes nodes. Each keeps its Raft state on a `local-path` volume (minikube's
`storage-provisioner-rancher` addon), created on the node where the pod first ran, so a restarted pod comes back on that
node with its log. Each node reports itself as its own Jaeger service (`dislock-0`, ...), so a trace shows which node
did what. Prometheus also stores the span metrics behind Jaeger's Monitor tab.

With `minikube -p dislock ip` = `$IP`: nodes on `$IP:30081..30083` (any node: `:30080`), Jaeger on `$IP:30686`,
Grafana on `$IP:30300/d/dislock-raft` and Prometheus on `$IP:30090`.

### Without Kubernetes: Docker/Podman Compose

`docker-compose.yml` runs the same three members (`dislock-0..2`) with Jaeger, Prometheus and Grafana in about 0.65 GB,
small enough for the default 2 GiB Podman machine. `demo-compose.sh` has the same commands as `demo.sh`, plus `race`
(N concurrent clients, exactly one may win), `replicas` (compare every node's local copy), `freeze-leader` and
`revive`. Runbook: `docs/demo-compose.md`.

```shell
./demo-compose.sh up            # build, start, wait for a leader; or: ./mvnw package -DskipTests && docker compose up -d --build
./demo-compose.sh watch
./demo-compose.sh kill-leader   # the node stays down until ./demo-compose.sh revive
```

Nodes on `localhost:8081..8083`, Jaeger on `:16686`, Grafana on `:3300/d/dislock-raft`, Prometheus on `:9090`.

The nodes are configured through environment variables (`DISLOCK_NODE_ID`, `DISLOCK_CLUSTER`, ...). Every
`dislock.*` key is documented in `src/main/resources/application.properties`.

Without Kubernetes, the application runs as a single-node cluster on port 8080 (`./mvnw quarkus:dev` keeps its data in
`target/data/`). The profiles `n1`, `n2` and `n3` start a local cluster on ports 8081–8083:
`java -Dquarkus.profile=n1 -jar target/quarkus-app/quarkus-run.jar`.

The measurements in `docs/evidence/` (latency through the leader and through a follower, mutual exclusion under
contention, and a leader kill under load) were taken on a running cluster; the script that produced them is not in
this repository.

Tests (`./mvnw test`):

- `RaftClusterTest`: elections, replication, failover, minority leaders, snapshots, restarts, pre-vote, and a
  randomized-partition run that checks acknowledged commands are never lost or duplicated. It uses an in-memory
  network that can partition nodes.
- `RaftTracingTest`: one trace spans propose, replicate and apply on every node.
- `FileRaftStorageTest`
- `LockStateMachineTest`
- `LockDocumentsTest`: the sample files load unchanged.
- `LockResourceTest`: the HTTP API on a single-node cluster.
