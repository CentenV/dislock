#!/usr/bin/env bash
# dislock on Docker/Podman Compose: three Raft members (dislock-0..2) on one machine, plus Jaeger, Prometheus, Grafana.
# The same commands as ./demo.sh (minikube), so the talk script works with either.
#
#   ./demo-compose.sh up               build the jar and the image, start everything, wait for a leader, print the URLs
#   ./demo-compose.sh down             stop and remove everything, Raft data included
#
#   ./demo-compose.sh watch            live view of the three Raft nodes (keep it open in a side terminal)
#   ./demo-compose.sh status           the same, once
#   ./demo-compose.sh seed             create the three sample locks (sent to a follower)
#   ./demo-compose.sh lock   [KEY]     lock via a follower   (default KEY: STORE_ITEM2_LOCK)
#   ./demo-compose.sh unlock [KEY]     unlock via a follower
#   ./demo-compose.sh get    [KEY]     read it from a follower as YAML (linearizable)
#   ./demo-compose.sh join   [KEY]     join a pool lock      (default KEY: ROLLARCOASTER_A)
#   ./demo-compose.sh race   [N]       N clients (default 30) try to lock one free lock at once, on all 3 nodes
#   ./demo-compose.sh replicas         each node's own copy of the lock table (stale reads): are they identical?
#   ./demo-compose.sh kill-leader      crash the leader (SIGKILL); it stays down until `revive`
#   ./demo-compose.sh freeze-leader    pause the leader (a hung process / lost network); `revive` resumes it
#   ./demo-compose.sh revive           start killed nodes and resume frozen ones; they rejoin and catch up
#   ./demo-compose.sh logs   [NODE]    follow a node's log (default: the leader)
#   ./demo-compose.sh open             open Jaeger and the Grafana dashboard in the browser
#   ./demo-compose.sh reset            wipe all Raft data and start a fresh cluster (term 1, no locks)
#
# Environment (all optional):
#   CONTAINER_CLI   docker or podman   (default: docker if its daemon answers, else podman)
set -euo pipefail
cd "$(dirname "$0")"

NODES=(dislock-0 dislock-1 dislock-2)
JAEGER=http://localhost:16686
GRAFANA=http://localhost:3300
PROMETHEUS=http://localhost:9090

usage() { sed -n '2,26p' "$0" | sed 's/^# \{0,1\}//'; }

# docker/podman. Shell aliases (alias docker=podman) don't reach scripts, so look for a working engine.
if [ -z "${CONTAINER_CLI:-}" ]; then
  if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then CONTAINER_CLI=docker
  elif command -v podman >/dev/null 2>&1; then CONTAINER_CLI=podman
  else echo "neither docker nor podman found" >&2; exit 1
  fi
fi
ct() { "$CONTAINER_CLI" "$@"; }
dc() {
  if [ "$CONTAINER_CLI" = podman ]; then
    # podman-compose directly: `podman compose` adds a banner to every call.
    if command -v podman-compose >/dev/null 2>&1; then podman-compose "$@"; else podman compose "$@"; fi
  else
    docker compose "$@"
  fi
}

url() { echo "http://localhost:$((8081 + ${1#dislock-}))"; }

# ------------------------------------------------------------------------------------------------ Raft helpers

leader() {
  for n in "${NODES[@]}"; do
    l=$(curl -s -m 1 "$(url "$n")/raft/status" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("leaderId") or "")' 2>/dev/null || true)
    [ -n "$l" ] && { echo "$l"; return; }
  done
  return 0   # no leader is not an error: set -e would end the script
}

follower() {  # a node that is up and not the leader
  local l; l=$(leader)
  for n in "${NODES[@]}"; do
    if [ "$n" != "$l" ] && curl -s -m 1 -o /dev/null "$(url "$n")/raft/status"; then echo "$n"; return; fi
  done
  echo "${NODES[0]}"
}

states() {  # "dislock-0=running dislock-1=exited ..."
  ct ps -a --filter name=dislock- --format '{{.Names}}={{.State}}' 2>/dev/null | tr '\n' ' ' || true
}

status() {
  python3 - "$(states)" <<'EOF'
import json, sys, urllib.request
state = dict(p.split("=", 1) for p in sys.argv[1].split() if "=" in p)
print("%-10s %-10s %-9s %5s  %-10s %8s %8s   %s" % ("node", "container", "role", "term", "leader", "commit", "applied",
                                                   "peers (leader's view: matchIndex)"))
for i in range(3):
    node = "dislock-%d" % i
    st = state.get(node, "-").split()[0].lower()
    try:
        s = json.load(urllib.request.urlopen("http://localhost:%d/raft/status" % (8081 + i), timeout=0.5))
    except Exception:
        print("%-10s %-10s %s" % (node, st, "DOWN" if st != "paused" else "FROZEN (no answer)"))
        continue
    peers = "  ".join("%s=%s" % (p["id"], p.get("matchIndex")) for p in s["peers"] if "matchIndex" in p)
    role = s["role"] + (" *" if s["role"] == "LEADER" else "")
    print("%-10s %-10s %-9s %5d  %-10s %8d %8d   %s" % (node, st, role, s["term"], s.get("leaderId") or "-",
                                                      s["commitIndex"], s["lastApplied"], peers))
EOF
}

wait_for_leader() {  # up to $1 seconds
  local i
  for ((i = 0; i < ${1:-60}; i++)); do
    [ -n "$(leader)" ] && return 0
    sleep 1
  done
  echo "no leader after ${1:-60}s; see: $CONTAINER_CLI logs dislock-0" >&2
  return 1
}

show() {  # METHOD PATH [curl args...]: send to a follower and show which node answered
  local f; f=$(follower); local method=$1 path=$2; shift 2
  echo "→ $method $path   (sent to $f, a follower)"
  curl -s -i -X "$method" "$(url "$f")$path" "$@" | python3 -c '
import sys
head, _, body = sys.stdin.read().partition("\r\n\r\n")
lines = head.split("\r\n")
print("←", lines[0])
for l in lines[1:]:
    if l.lower().startswith(("x-dislock-node", "etag", "location", "retry-after")): print("  ", l)
print(body)'
}

seed() {
  local f s; f=$(follower)
  for s in sample_singleSimple_lock_2.yaml sample_singleSimple_lock_1.yaml sample_pool_lock_1.yaml; do
    code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT "$(url "$f")/locks/$(awk '/key:/{print $2; exit}' "$s")" \
      -H 'Content-Type: application/yaml' --data-binary @"$s")
    echo "$s → $code (via $f)"
  done
}

# ------------------------------------------------------------------------------------------------ commands

cmd=${1:-help}
case "$cmd" in
  up)
    if ! command -v java >/dev/null 2>&1 || ! java -version >/dev/null 2>&1; then
      [ -d "$HOME/.sdkman/candidates/java/current" ] && export JAVA_HOME="$HOME/.sdkman/candidates/java/current" \
        PATH="$HOME/.sdkman/candidates/java/current/bin:$PATH"
    fi
    if [ "$CONTAINER_CLI" = podman ] && ! podman info >/dev/null 2>&1; then
      echo "==> starting the Podman machine"; podman machine start
    fi
    echo "==> building the application (target/quarkus-app)"
    ./mvnw -B -q package -DskipTests
    grep -q '^DISLOCK_RAFT_SECRET=' .env 2>/dev/null || echo "DISLOCK_RAFT_SECRET=$(openssl rand -hex 16)" >> .env
    echo "==> building the image and starting the stack ($CONTAINER_CLI)"
    dc build dislock-0 >/dev/null
    dc up -d >/dev/null 2>&1 || dc up -d
    echo "==> waiting for a leader"
    wait_for_leader 90
    sleep 2   # let the followers report in
    status
    cat <<EOF

dislock     dislock-0 $(url dislock-0)   dislock-1 $(url dislock-1)   dislock-2 $(url dislock-2)
Jaeger      $JAEGER
Grafana     $GRAFANA/d/dislock-raft   (anonymous read-only; admin / dislock)
Prometheus  $PROMETHEUS

Next: ./demo-compose.sh watch   (and ./demo-compose.sh help)
EOF
    ;;
  down) dc down -v ;;
  status) status ;;
  watch) while true; do clear; date +%T; status; sleep 1; done ;;
  seed) seed ;;
  lock) show POST "/locks/${2:-STORE_ITEM2_LOCK}/lock" -H "Idempotency-Key: $(uuidgen)" ;;
  unlock) show POST "/locks/${2:-STORE_ITEM2_LOCK}/unlock" -H "Idempotency-Key: $(uuidgen)" ;;
  get) show GET "/locks/${2:-STORE_ITEM2_LOCK}" -H 'Accept: application/yaml' ;;
  join) show POST "/locks/${2:-ROLLARCOASTER_A}/pool" ;;
  race)
    # One free lock, N clients released at the same instant, spread round-robin over the three nodes. Exactly one
    # may win; everyone else must get 409 ALREADY_LOCKED.
    python3 - "${2:-30}" <<'EOF'
import json, sys, threading, urllib.request, urllib.error
n, key = int(sys.argv[1]), "RACE_LOCK"
def call(port, method, path, body=None, headers=None):
    req = urllib.request.Request("http://localhost:%d%s" % (port, path), data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=10) as r: return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e: return e.code, json.loads(e.read() or b"{}")
    except Exception as e: return 0, {"error": type(e).__name__}
up = [p for p in (8081, 8082, 8083) if call(p, "GET", "/raft/status")[0] == 200]
code, _ = call(up[0], "PUT", "/locks/" + key, b"kind: singleSimple\nlock:\n  key: RACE_LOCK\n  status: false\n",
               {"Content-Type": "application/yaml"})
print("reset %s to unlocked → %d; %d clients on nodes %s" % (key, code, n, ", ".join("dislock-%d" % (p - 8081) for p in up)))
results, start = [None] * n, threading.Barrier(n)
def client(i):
    port = up[i % len(up)]
    start.wait()
    results[i] = (port,) + call(port, "POST", "/locks/%s/lock" % key)
threads = [threading.Thread(target=client, args=(i,)) for i in range(n)]
for t in threads: t.start()
for t in threads: t.join()
wins = [(p, b) for p, c, b in results if c == 200]
refused = sum(1 for _, c, b in results if c == 409)
other = [(p, c, b.get("error")) for p, c, b in results if c not in (200, 409)]
for p, b in wins: print("  WON   via dislock-%d   revision (fencing token) %s" % (p - 8081, b.get("revision")))
print("  %d × 409 ALREADY_LOCKED" % refused)
for p, c, e in other: print("  other via dislock-%d: %d %s" % (p - 8081, c, e))
print("RESULT: %s" % ("PASS, exactly one winner" if len(wins) == 1 and not other else
                      "FAIL, %d winners" % len(wins) if len(wins) != 1 else "PASS with %d errors" % len(other)))
EOF
    ;;
  replicas)
    # Each node's local copy (stale=true: no forwarding, no ReadIndex). Identical tables = the replicas agree.
    python3 - <<'EOF'
import hashlib, json, urllib.request
copies = {}
for i in range(3):
    try:
        copies["dislock-%d" % i] = json.load(urllib.request.urlopen(
            "http://localhost:%d/locks?stale=true" % (8081 + i), timeout=2))
    except Exception:
        copies["dislock-%d" % i] = None
def summary(doc):
    l = doc["lock"]
    return "status=%s" % l.get("status") if doc["kind"] == "singleSimple" else "pool=%d" % len(l.get("pool") or [])
for node, docs in copies.items():
    if docs is None:
        print("%-10s DOWN" % node); continue
    canon = json.dumps(sorted(docs, key=lambda d: d["lock"]["key"]), sort_keys=True)
    print("%-10s %2d locks  digest %s   %s" % (node, len(docs), hashlib.sha256(canon.encode()).hexdigest()[:12],
          "  ".join("%s(%s, rev %s)" % (d["lock"]["key"], summary(d), d.get("revision"))
                    for d in sorted(docs, key=lambda d: d["lock"]["key"]))))
digests = {json.dumps(sorted(d, key=lambda x: x["lock"]["key"]), sort_keys=True) for d in copies.values() if d is not None}
print("RESULT: %s" % ("identical on every live node" if len(digests) == 1 else "DIFFERENT (a node may still be catching up; retry)"))
EOF
    ;;
  kill-leader)
    l=$(leader); [ -n "$l" ] || { echo "no leader right now"; exit 1; }
    echo "killing the leader $l (SIGKILL, no shutdown) at $(date +%T)"
    ct kill "$l" >/dev/null ;;
  freeze-leader)
    l=$(leader); [ -n "$l" ] || { echo "no leader right now"; exit 1; }
    echo "freezing the leader $l at $(date +%T): it is alive but answers nobody"
    ct pause "$l" >/dev/null ;;
  revive)
    for s in $(states); do
      n=${s%%=*}; st=$(echo "${s#*=}" | tr '[:upper:]' '[:lower:]')
      case "$st" in
        paused) echo "resuming $n"; ct unpause "$n" >/dev/null ;;
        running) ;;
        *) echo "starting $n ($st)"; ct start "$n" >/dev/null ;;
      esac
    done ;;
  logs) ct logs -f --tail 50 "${2:-$(leader)}" ;;
  open)
    open "$JAEGER/search?service=$(follower)"
    open "$GRAFANA/d/dislock-raft?refresh=5s" ;;
  reset)
    ct rm -f "${NODES[@]}" >/dev/null 2>&1 || true
    for v in data-0 data-1 data-2; do ct volume rm -f "dislock_$v" >/dev/null 2>&1 || true; done
    dc up -d dislock-0 dislock-1 dislock-2 >/dev/null 2>&1 || dc up -d dislock-0 dislock-1 dislock-2
    wait_for_leader 90; sleep 2; status ;;
  *) usage ;;
esac
