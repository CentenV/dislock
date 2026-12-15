# Demo runbook: Docker/Podman Compose (no minikube)

The same demo as section 3 of `presentation-prep.md`, on three containers instead of a 3-node minikube cluster.
`./demo-compose.sh` has the same commands as `./demo.sh`, so the talk script carries over word for word, plus
`race`, `replicas`, `freeze-leader` and `revive`.

Footprint: about 0.65 GB in the VM (3 × ~150 MB JVMs, Jaeger 45 MB, Prometheus 30 MB, Grafana 130 MB), so it fits
the default 2 GiB Podman machine. `up` takes ~40 s, `reset` ~8 s.

| | URL |
|---|---|
| dislock-0 / -1 / -2 | http://localhost:8081 · :8082 · :8083 |
| Jaeger | http://localhost:16686 |
| Grafana | http://localhost:3300/d/dislock-raft (no login; admin / dislock) |
| Prometheus | http://localhost:9090 |

## 1. Pre-flight (30 min before class)

```shell
minikube stop -p dislock; minikube stop -p minikube    # frees the RAM those VMs hold (both were running)
./demo-compose.sh up        # starts the Podman machine if needed, builds, starts everything, waits for a leader
./demo-compose.sh reset     # fresh cluster: term 1, empty log
./demo-compose.sh seed      # the three sample locks → 201 201 201
for i in 1 2 3 4 5; do ./demo-compose.sh lock >/dev/null; ./demo-compose.sh unlock >/dev/null; done   # warm up the JVMs
./demo-compose.sh replicas  # RESULT: identical on every live node
```

Then open and leave open:

1. **Terminal A** (font ≥ 20 pt): `./demo-compose.sh watch`
2. **Terminal B** (font ≥ 20 pt): empty, for the commands below
3. **Jaeger** http://localhost:16686/search: Service = a **follower** (not the `*` row in Terminal A), Operation =
   `POST /locks/{key}/lock`, Lookback = *Last 5 minutes*. Zoom 125–150%.
4. **Grafana** http://localhost:3300/d/dislock-raft (optional, for monitoring questions)
5. Slides, with the backup screenshots

## 2. On stage (≈ 70 s, slide 4)

| Say | Do | You should see |
|---|---|---|
| "Three nodes: this one's the leader, term 1." | point at Terminal A | one `LEADER *`, two `FOLLOWER`, same commit index |
| "I lock a key, sending it to a **follower**…" | `./demo-compose.sh lock` | `200 OK`, `X-Dislock-Node: <leader>`, `revision` |
| "…and here's that one request in Jaeger: entered on a follower, forwarded to the leader, written to disk on both followers, applied on all three." | Jaeger → **Find Traces** → newest | `dislock.forward` → `raft.propose` → `raft.replicate` ×2, `raft.apply` ×3; ~5–10 ms |
| "Now I kill the leader: SIGKILL, no clean shutdown." | `./demo-compose.sh kill-leader` | Terminal A: `exited DOWN`, then within ~1–2 s a new `LEADER *`, term 2 |
| "The lock survived the crash: it's still locked." | `./demo-compose.sh lock` | `409 ALREADY_LOCKED`, answered by the new leader |
| "And here's the election." | Jaeger: Service = new leader, Operation = `raft.election` | one `raft.request_vote` granted, one error (the dead node) |
| "Bring the dead node back: it rejoins as a follower and catches up from its disk." | `./demo-compose.sh revive` | after ~1 s: `FOLLOWER`, same term and commit index as the others |

Difference from minikube: nothing restarts the killed node by itself; it stays `DOWN` until `revive`. That makes the
point clearer: the cluster carries on with 2 of 3.

## 3. Extra proof, if there's time or a question asks for it

```shell
./demo-compose.sh race 30      # 30 clients, spread over all 3 nodes, grab one free lock at the same instant
```
Expected: `WON` exactly once, with its fencing token, `29 × 409 ALREADY_LOCKED`, `RESULT: PASS, exactly one winner`.
*"Never gives the same lock to two clients."*

```shell
./demo-compose.sh replicas     # each node's OWN copy of the lock table (stale reads, nothing forwarded)
```
Expected: same lock count and the same digest on every node. Run it after `kill-leader` (2 rows match, 1 `DOWN`) and
again after `revive` (all 3 match, including writes the dead node missed). *"One ordered log → identical copies."*

```shell
./demo-compose.sh freeze-leader   # pause the leader: alive, but answers nobody (a GC stall or a lost network)
./demo-compose.sh lock            # 200 from the new leader: the majority moved on without it
./demo-compose.sh revive          # the old leader wakes up, sees the higher term, steps down to FOLLOWER
```
*"No split brain: the old leader can't keep acting as leader, because it would need a majority."*

Verified on this setup (Podman 6.2, libkrun VM, 2 GiB): failover term 1 → 2 in ~1 s; killed node back and caught up
1 s after `revive`; race 1 winner / 29 refused; replicas identical before, during and after failures; one trace
spanning all three nodes.

## 4. If something misbehaves

**On stage: stop and switch to the screenshots.** Afterwards:

| Symptom | Fix |
|---|---|
| `Cannot connect to Podman` | `podman machine start` (`up` does this for you) |
| `bad interpreter` from podman-compose | `brew reinstall podman-compose` (a Homebrew Python upgrade breaks it) |
| `watch` shows every node `DOWN` | `podman ps -a`; `./demo-compose.sh revive`, or `./demo-compose.sh up` |
| No leader / odd state | `./demo-compose.sh reset` (~8 s, then `seed` again) |
| Jaeger shows no traces | wait 1–2 s (export runs every second); check Lookback; pick a node that is up |
| Port already in use | change the left-hand port in `docker-compose.yml` (Grafana is on 3300 because 3000 was taken) |
| Everything slow | `podman machine stop; podman machine set --memory 3072; podman machine start` |

When done: `./demo-compose.sh down` (removes containers and Raft data; `podman machine stop` frees the VM).
