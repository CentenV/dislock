# dislock: presentation prep

**Talk:** today, Tuesday Dec 8, in class. **5 minutes = 4:00 talking + 1:00 questions**, hard cut-off.
**Due by 2:00 pm today:** `slides.pdf` or `slides.pptx`.

Rubric (60 pts): what you did + key ideas, with a diagram (15) · why it matters and to whom (10) · **does it work,
honestly vs. the proposal (20)** · answering questions from your own understanding (10) · clarity and timing (5).

---

## 0. Today's checklist

- [ ] Fill in section 5 (*goals vs. results*) from **your actual proposal**. I didn't have it; the goals listed there
      are inferred from the README.
- [ ] Build the 5 slides from section 1 and export **slides.pdf** (16:9, body text ≥ 24 pt, ≤ 30 words of text per
      slide). Submit by 2:00 pm.
- [ ] Take two screenshots during a rehearsal (Cmd-Shift-4): the Jaeger **lock trace** and the Jaeger **election
      trace**. Put them in the slides. They are your fallback if the live demo fails.
- [ ] Rehearse 3× with a timer, out loud. If you're over 4:00, cut the lines marked *(cut if long)*.
- [ ] Read section 7 (*what changed tonight*) until you can explain every item in your own words.
- [ ] 30 min before class: run the pre-flight in section 3.

---

## 1. The talk, slide by slide (4:00)

About 140 words/minute. The script below is ≈ 520 words plus ~25 s of demo actions. Say it in your own words; don't
read it.

### Slide 1: What I built (0:00 – 0:35)

**On the slide:** *dislock: a lock service that survives server crashes*. Three boxes (servers) with one crossed out,
and the caption *"2 of 3 alive → still works, never double-grants a lock"*.

> "I built dislock, a lock service that keeps working when a server dies. A lock is how programs say *I'm using this,
> everyone else wait*: a do-not-disturb sign for a shared resource. Keep that sign on one server and when it crashes,
> nobody can lock anything. So I run three copies that agree on every change using **Raft**, a consensus algorithm,
> which I implemented from scratch in Java. You can send a request to any server. While two of the three are alive it
> keeps working, and it never gives the same lock to two clients."

### Slide 2: Why it matters, and to whom (0:35 – 1:10)

**On the slide:** three examples drawn from the sample locks: *store item checkout (STORE_ITEM2_LOCK)* · *a ride with
limited seats (ROLLARCOASTER_A pool)*. Then *before: single server = single
point of failure; ZooKeeper/etcd = big black box.*

> "Who cares? Anyone running many copies of a service that must not do the same thing twice: two workers selling the
> last item in the store, more riders boarding than the coaster has seats, a nightly job running twice. Before, you had
> two choices. A single lock server is a single point of failure. ZooKeeper or etcd work, but they're large systems you
> treat as a black box, and when a failover is slow it's hard to see why. *(cut if long:)* My twist: you can follow
> every request across all three servers in Jaeger, and see what consensus did and how long it took."

### Slide 3: Key ideas + diagram (1:10 – 2:10), the 15-point slide

**On the slide:** the architecture diagram from section 2 (the request path), plus three one-line bullets:
**majority (2 of 3)** · **one ordered log → identical copies** · **fencing token = log index**.

> "A client can call any node. If that node isn't the leader, it forwards the request. The leader appends the request
> to its **log**, writes it to disk, and sends it to the followers over plain HTTP. When two of three have it on disk,
> it's **committed**, and every node applies it to its own copy of the lock table **in the same order**. That's why all
> copies agree.
> Three ideas make it work. **One:** every decision needs a majority, so a crashed or cut-off server can't act alone
> and there can't be two leaders. **Two:** every change gets the log position as a revision. It only grows, so it doubles
> as a **fencing token**: the protected resource can reject a client holding an old lock. **Three:** the leader stores
> the request's trace ID *inside the log entry*, so the followers' work appears in the same trace."

### Slide 4: Does it work? Live demo (2:10 – 3:20)

**On the slide (backup):** the two Jaeger screenshots. Switch to the terminal and browser for the live version.

| Say | Do |
|---|---|
| "Three nodes: this one's the leader, term 1." | point at the `demo.sh watch` window |
| "I lock a key, sending it to a **follower**…" | `./demo.sh lock` → `200`, `X-Dislock-Node: <leader>` |
| "…and here's that one request in Jaeger. It entered on dislock-1, was forwarded to the leader, which proposed it. Both followers wrote it to disk, all three applied it: about 5 ms end to end." | Jaeger tab → **Find Traces** → newest trace |
| "Now I kill the leader." | `./demo.sh kill-leader` |
| "About a second and a half later: new leader, term 2. The lock survived: it's still locked." | watch window; `./demo.sh lock` → `409 ALREADY_LOCKED` |
| "And here's the election: it asked both peers; one voted yes; the dead one failed." | Jaeger: service = new leader, operation `raft.election` |

Don't wait for the killed pod to come back on stage (it takes 3–20 s; that's Kubernetes, not Raft). Mention it if it
happens while you talk.

### Slide 5: Evidence + goals (3:20 – 4:00)

**On the slide:** the failover plot (`docs/evidence/failover.svg`), the 3-row numbers table from section 4, and a
✅/⚠️ goals list.

> "Beyond the demo I measured it. Writes take about 1.4 ms through the leader and 2.3 through a follower. Eight clients
> fought over one lock for 15 seconds: 1,300 acquisitions, zero overlaps, fencing tokens always increasing. Killing the
> leader under load: about 1.2 seconds with no leader, then 617 acknowledged writes and none lost or duplicated on any
> copy. I met *[your goals]*. Not done: locks don't expire if their holder crashes, and you can't add servers while it
> runs. *(cut if long:)* Biggest lesson: the hard bugs weren't in Raft; they were in the deployment: default trace
> sampling and DNS caching. Thanks!"

---

## 2. Diagrams (at least one is required: use the first)

### Request path (slide 3)

```mermaid
flowchart LR
    C["Client<br/>(curl, app)"] -- "POST /locks/K/lock" --> F1
    subgraph cluster["dislock cluster (3 nodes)"]
        F1["dislock-1<br/>follower"] -- "① forward" --> L["dislock-0<br/>LEADER"]
        L -- "② append + fsync<br/>③ AppendEntries (HTTP)" --> F1
        L -- "③ AppendEntries (HTTP)" --> F2["dislock-2<br/>follower"]
        F1 -. "④ on disk ✓" .-> L
        F2 -. "④ on disk ✓" .-> L
    end
    L -- "⑤ 2 of 3 → committed → applied on every node<br/>reply: 200, revision = fencing token" --> C
    cluster -. "traces + metrics (OTLP)" .-> J["Jaeger · Prometheus · Grafana"]
```

ASCII version, if Mermaid isn't an option on your slide tool (or render the block above at https://mermaid.live and
export a PNG):

```
 client ──POST /locks/K/lock──► dislock-1 (follower) ──forward──► dislock-0 (LEADER)
                                                                   │ 1. append to log, fsync
                                ┌──── AppendEntries (HTTP) ────────┤ 2. send to followers
                                ▼                                  ▼
                        dislock-1: fsync ✓                 dislock-2: fsync ✓
                                └──────── 2 of 3 have it ──────────┘
                                                 │ 3. committed → every node applies it, same order
 client ◄──── 200 {status: true, revision: 42} ──┘    (revision = fencing token)
```

### Inside one node (for questions)

```mermaid
flowchart TB
    API["REST API /locks<br/>YAML or JSON · Idempotency-Key · ETag = revision"] --> SVC["LockService"]
    SVC -- "writes: submit()" --> RAFT["Raft core (RaftNode)<br/>election · replication · commit · ReadIndex · snapshots"]
    SVC -- "reads: readIndex(), then local read" --> SM
    RAFT -- "committed entries, in log order" --> SM["Lock state machine<br/>locks · revisions · idempotency cache"]
    RAFT --> DISK[("Disk: term/vote · CRC-checked log · snapshot<br/>fsync before every ack")]
    RAFT <-- "/raft/votes · /raft/entries · /raft/snapshot" --> PEERS["other nodes"]
```

### What Jaeger shows (backup slide text)

One lock request sent to a follower (real trace from the minikube cluster):

```
dislock-0  POST /locks/{key}/lock      13.5 ms   ← the client hit a follower
└ dislock-0  dislock.forward           11.9 ms
  └ dislock-2  POST /locks/{key}/lock   6.5 ms   ← the leader
    └ dislock-2  raft.propose           4.5 ms   append → majority on disk → applied
      ├ dislock-1  raft.replicate       1.0 ms   followers persist the entry (fsync)
      ├ dislock-0  raft.replicate       0.7 ms
      ├ dislock-2  raft.apply                    every node applies it
      ├ dislock-1  raft.apply
      └ dislock-0  raft.apply
```

An election after killing the leader:

```
dislock-1  raft.election (term 17, outcome: won)   13.9 ms
├ dislock-1  raft.request_vote → dislock-0          granted
└ dislock-1  raft.request_vote → dislock-2          ERROR (the killed leader)
```

---

## 3. Demo runbook

### Pre-flight (30 min before class; the cluster runs in minikube on your laptop)

```shell
minikube -p dislock status || ./demo.sh up    # starts the 3-node cluster if stopped
./demo.sh up                                # only if something was changed or deleted; prints all URLs
./demo.sh reset                       # fresh cluster: term 1, empty log (~10 s)
./demo.sh seed                        # the three sample locks
for i in 1 2 3 4 5; do ./demo.sh lock >/dev/null; ./demo.sh unlock >/dev/null; done   # warm up the JVMs
```

Then open, in this order, and leave them open:

1. **Terminal A** (font ≥ 20 pt): `./demo.sh watch`. Shows role, term, leader and commit index per node.
2. **Terminal B** (font ≥ 20 pt): empty, ready for `./demo.sh lock` / `kill-leader`.
3. **Browser tab: Jaeger** `http://192.168.64.5:30686/search`: Service = a *follower* (one that isn't leader in
   Terminal A), Operation = `POST /locks/{key}/lock`, Lookback = *Last 5 minutes*. Zoom to 125–150%.
4. **Browser tab: Grafana** `http://192.168.64.5:30300/d/dislock-raft` (no login needed). Optional; good for questions
   about monitoring.
5. Slides, with the backup screenshots.

The IP comes from `minikube -p dislock ip`. Check it hasn't changed since you bookmarked it. Do not disturb mode on, charger
plugged in, display mirrored.

### On stage

```shell
./demo.sh lock            # 200 from the leader (see X-Dislock-Node); request went to a follower
# Jaeger: Find Traces → open the newest trace
./demo.sh kill-leader     # watch Terminal A: DOWN → new leader, term +1 within ~1.5 s
./demo.sh lock            # 409 ALREADY_LOCKED: the lock state survived the crash
# Jaeger: Service = the new leader, Operation = raft.election → Find Traces
```

**If anything misbehaves, stop and switch to the screenshots.** Say "here's the same thing from my rehearsal" and keep
going. Never debug on stage. To recover afterwards: `./demo.sh reset`.

---

## 4. Evidence ("Does it work?": 20 pts)

Measured on the minikube cluster: 3 pods on one laptop VM (2 vCPU), Raft over
HTTP/1.1 + JSON, **fsync on every write**. Raw output: `docs/evidence/`.

**Latency.** One client, requests one at a time:

| Request path | p50 | p95 | p99 |
|---|---:|---:|---:|
| write (lock/unlock) via the leader | 1.4 ms | 5.4 ms | 8.8 ms |
| write via a follower (forwarded) | 2.3 ms | 6.7 ms | 10.7 ms |
| linearizable read via the leader (ReadIndex) | 0.4 ms | 2.3 ms | 3.8 ms |
| linearizable read via a follower (forwarded) | 0.8 ms | 3.3 ms | 4.6 ms |
| stale read from a follower's own copy | 0.2 ms | 0.4 ms | 1.1 ms |

**Mutual exclusion.** 8 clients spread over the 3 nodes, all fighting for one lock for 15 s: **1,309 acquisitions,
9,823 refusals (409), 0 overlapping holds, fencing tokens strictly increasing, 0 errors.**

**Leader crash under load.** A client writes ~20/s to a follower; the leader is force-killed at t = 5 s:

| | |
|---|---|
| Time with no leader (gap between successful writes) | **1.2 s** (1.2–1.6 s over three runs; the election timeout is 1–2 s) |
| Requests answered 503 meanwhile (retried with the same Idempotency-Key) | 13 |
| Acknowledged writes | 617 |
| Killed node back: process restarted / rejoined and caught up | 2.8 s after the kill / < 0.1 s after that |
| All 3 copies hold exactly the acknowledged writes | **yes: none lost, none duplicated** |

Plot: `docs/evidence/failover.svg` (open it in a browser; it drops straight into slides).

**Automated tests: 58, all passing** (`./mvnw test`). The strongest is
`RaftClusterTest.acknowledgedCommandsSurviveRandomPartitionsExactlyOnce`: a 5-node cluster gets 15 random network
partitions while a client writes, and the test checks that no acknowledged command is lost or applied twice. Others:
a cut-off leader's uncommitted writes are discarded, a lagging follower catches up through a snapshot, a restart
recovers from disk, and pre-vote keeps an isolated node from disrupting the cluster.

**Caveats.** Say these before someone asks. Everything runs on one laptop, so network latency is ~0.1 ms. Across real
machines every write pays one round-trip to a majority. Latency was measured one request at a time, not as maximum
throughput.

---

## 5. Goals vs. results. ⚠️ Replace with your proposal's goals

I didn't have your proposal; these are inferred from the README. Be explicit on slide 5 about anything you proposed and
didn't do. The rubric rewards honesty.

| Goal (verify against your proposal) | Status | Evidence |
|---|---|---|
| Raft from scratch: election, log replication, durable storage | ✅ | tests, live kill-the-leader demo |
| Nodes talk over REST (no RPC framework) | ✅ | `/raft/votes`, `/raft/entries`, `/raft/snapshot` |
| Lock kinds from the sample YAMLs (singleSimple, pool) work unchanged; all locks are manual | ✅ | `LockDocumentsTest`, `demo.sh seed` |
| Tolerates 1 of 3 failures without losing acknowledged writes | ✅ | failover table: 1.2 s outage, 0 lost |
| Mutual exclusion + fencing tokens | ✅ | contention table |
| End-to-end tracing (OpenTelemetry → Jaeger) | ✅ | demo; needed config fixes (section 7) |
| Metrics (Prometheus/Grafana) | ✅ | Grafana dashboard, Jaeger Monitor tab |
| Lock expiry / leases (TTL) if the holder dies | ❌ not built | a crashed holder's lock stays locked until someone unlocks it |
| Adding/removing servers at runtime | ❌ not built | membership is fixed in config |
| Tested across real machines | ⚠️ one laptop only | |

---

## 6. Q&A prep (1 minute: aim for 15–20 s answers)

If asked to show code, these are the places to open:

| Topic | Where |
|---|---|
| Voting, pre-vote, leader stickiness | `RaftNode.java:347` `handleVoteRequest` (stickiness at `:357`) |
| Log replication / consistency check / truncation | `RaftNode.java:393` `handleAppendEntries` |
| Commit rule (majority, current term only) | `RaftNode.java:841` `advanceCommitIndex`; the no-op at `:650` |
| Linearizable reads (ReadIndex) | `RaftNode.java:305` `readIndex` |
| Per-follower replication loop | `RaftNode.java:700` `replicate` |
| Check-quorum (cut-off leader steps down) | `RaftNode.java:538` |
| Lock semantics / idempotency cache | `LockStateMachine.java:69` `applyCommand`, `:156` `setStatus`, `:173` `join` |
| Trace context stored in the log entry | `RaftTelemetry.java:85` `inject`, `:111` `startReplicate` |
| Disk format (CRC per record, fsync, torn-tail repair) | `FileRaftStorage.java:93` `append`, `:160` `load` |
| Follower forwarding | `LockResource.java:251` `withLeader`, `LeaderRouter.java:70` `forward` |
| The randomized partition test | `RaftClusterTest.java:210` |

**Why Raft and not Paxos?** Same guarantees. Raft splits the problem into leader election, log replication and safety,
which makes it easier to implement and reason about, and the paper spells out every rule.

**Why not just use etcd or ZooKeeper?** In production you probably should. The point was to build and *see* the
mechanism. What I add is visibility: one trace shows the forward, the replication on each follower and the apply on
every node.

**How do you avoid two leaders (split brain)?** A leader needs votes from a majority in a term, and each node votes once
per term, persisted to disk before answering. Two majorities of 3 always overlap, so two leaders can't share a term. An
old leader learns the new term on its next contact and steps down. With check-quorum it also steps down by itself if it
can't reach a majority for an election timeout.

**What if the leader crashes in the middle of my request?** If the entry wasn't committed, the new leader overwrites it
and the client gets a 503 ("leadership lost, retry"). If it was committed, it survives. Either way the client should
retry *with the same `Idempotency-Key`*. The results of keyed requests are part of the replicated state, so the new
leader returns the original answer instead of applying it twice. That's how the failover test gets zero duplicates.

**How are reads consistent without writing to the log?** ReadIndex. The leader notes its commit index, confirms it's
still leader with one heartbeat round to a majority, waits until it has applied up to that index, then reads locally.
`?stale=true` skips all that (0.2 ms vs 0.4 ms) but may be slightly behind.

**What's a fencing token, and why do I need it?** The revision returned when you lock: the Raft log index, which only
grows. A client can pause (GC, network) and still *think* it holds a lock that someone else has since acquired. If the
protected resource remembers the highest token it has seen and rejects lower ones, the stale client can't do damage.

**What happens if a client crashes while holding a lock?** Honest answer: it stays locked until someone unlocks it.
There are no leases/TTLs yet. Also, a `singleSimple` lock has no owner, so any client may unlock it. Future work: leases
whose expiry the leader decides and commits through the log, plus an owner token required to unlock.

**Why REST and not gRPC?** Simplicity and debuggability: you can `curl` any Raft endpoint, and it was a project goal. The
cost is JSON and HTTP/1.1 overhead, and only one request in flight per follower (no pipelining).

**How does tracing work across nodes?** The leader opens a `raft.propose` span and stores its W3C trace context in the log
entry itself. Followers create their `raft.replicate`/`raft.apply` spans as children of that stored context. Heartbeats
and `/raft/*` HTTP calls aren't traced, otherwise 10 heartbeats a second would drown everything.

**How is data kept safe on disk?** Term and vote are written atomically (temp file + rename). The log is append-only,
with a CRC on each record and an fsync before any acknowledgement. A half-written last record from a crash is cut off on
restart; corruption anywhere else stops the node rather than silently losing data. Every 1,000 entries the log is
compacted into a snapshot, and lagging followers are sent the snapshot.

**What are pre-vote and check-quorum?** Pre-vote: before starting an election, a node asks "would you vote for me?"
without changing anything, so a node that was cut off can't come back and force a needless election by bumping the
term. Check-quorum: a leader that can't reach a majority steps down instead of pretending to lead.

**How did you choose the timeouts?** Heartbeat 100 ms, election timeout randomized between 1 and 2 s, RPC timeout 500 ms.
That's ~10 missed heartbeats before anyone suspects the leader, and the randomization keeps nodes from splitting the vote.
This is also why the measured outage is ~1.2–1.6 s.

**Why 3 nodes?** It tolerates 1 failure (needs 2 of 3). Five would tolerate 2, at the cost of one more copy per write.

**How did you test it?** An in-memory network that can cut links between nodes in either direction, plus a randomized
partition test that checks the core promise: nothing acknowledged is lost, nothing is applied twice. Then the
measurements on a real Kubernetes cluster.

**What would make it faster?** Batching many client commands into one fsync and one AppendEntries (group commit),
pipelining AppendEntries, and a binary encoding instead of JSON.

**What was hardest?** *(Pick what's true for you.)* The Raft subtleties: entries from an old term only commit through a
new entry of the current term, hence the no-op on election. Exactly-once retries across leader changes. And the
operational surprises in section 7.

---

## 7. What changed tonight (code review fixes). Understand these before Q&A

Before these fixes, the packaged app **could not start**, and Jaeger would have shown almost nothing. All 58 tests pass
after them.

1. **The app crashed at startup** (`NodeHeaderFilter`, `ClusterSecretFilter`). In Quarkus 4, RESTEasy creates its
   filters very early ("static init"), before runtime config such as the node id is available. Both filters injected
   `DislockConfig`, so startup failed with *"Could not find a mapping for DislockConfig"*. Fix: mark them
   `@ApplicationScoped`. RESTEasy then gets a lightweight proxy, and the real filter is created on the first request.
2. **No telemetry was exported at all** (`application.properties`). Quarkus 4 sends OTLP over HTTP
   on port **4318** by default; the config pointed at 4317, the gRPC port. Fix: use 4318.
3. **Only 10% of traces were recorded.** Quarkus 4's default sampler keeps 1 trace in 10, so a demo `curl` would show up
   in Jaeger about once in ten tries, and elections almost never. Fix: `quarkus.otel.traces.sampler=parentbased_always_on`.
   Spans are also now exported every 1 s instead of every 5 s.
4. **A restarted node stayed out of the cluster for up to 30 s** (`Dockerfile.jvm`). A recreated pod gets a new IP, but
   the JVM caches DNS answers for 30 s. The leader kept calling the dead IP, and the restarted node couldn't hold an
   election either, because pre-vote correctly stops the healthy majority from listening to it. Fix: JVM DNS cache TTL
   of 1 s. After that, the restarted node rejoined **120 ms** after starting.
5. **Every forwarded read left a red "error" span** (`RaftNode.readIndex`). The read span was started before checking
   leadership, so on followers (which simply forward) it was marked as failed. Fix: check first, then start the span.
   There's a new test for this.
6. **Election spans could leak** (`RaftNode.startElection`). A candidate whose election timed out started a new
   pre-vote without closing the old election span. Fix: close it as `timeout` whenever a new round starts.
7. Test harness only: REST Assured 6 refused to send YAML bodies, so the API tests that send YAML
   (`LockResourceTest`) failed before reaching the server. Fix: tell it to encode YAML as text.

**New files:** `k8s/` (cluster, Jaeger, Prometheus/Grafana values, dashboard), `demo.sh`,
`docs/evidence/`, this file.

**Found but not changed** (honest answers if asked; none affect the demo):
- No lock leases/TTL and no ownership check on `unlock` (design limitation, section 5).
- The idempotency cache stores the full lock with each remembered result. For a big pool whose members join with
  idempotency keys, memory and snapshot size grow with (pool size)², e.g. ~5k joins → hundreds of MB.
- A forward that *times out* is reported as `LEADER_UNREACHABLE`, but the leader may still have applied it. It should
  say "outcome unknown, retry with the same Idempotency-Key".
- `follower-mode=redirect` sends cluster-internal URLs (e.g. `http://dislock-1.dislock-peers:8080`) that outside clients
  can't reach.

---

## 8. Numbers to remember

| | |
|---|---|
| Cluster | 3 nodes, majority = 2, tolerates 1 failure |
| Timeouts | heartbeat 100 ms · election 1–2 s (random) · RPC 500 ms |
| Write latency (p50) | 1.4 ms via the leader, 2.3 ms via a follower (one laptop) |
| Failover | ~1.2–1.6 s without a leader; 0 acknowledged writes lost |
| Contention | 8 clients, 15 s, 1,309 acquisitions, 0 overlaps |
| Tests | 58, including randomized partitions over 5 nodes |
| Snapshot | every 1,000 applied entries |
