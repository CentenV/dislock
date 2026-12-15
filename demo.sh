#!/usr/bin/env bash
# dislock on a multi-node minikube cluster: one Raft member per Kubernetes node.
#
#   ./demo.sh up                     start the minikube cluster (if needed), build the image, deploy everything
#   ./demo.sh down                   delete the minikube cluster (all data, all nodes)
#
#   ./demo.sh watch                  live view of the three Raft nodes (keep it open in a side terminal)
#   ./demo.sh status                 the same, once
#   ./demo.sh pods                   which Kubernetes node each pod runs on
#   ./demo.sh seed                   create the three sample locks (sent to a follower)
#   ./demo.sh lock   [KEY]           lock via a follower   (default KEY: STORE_ITEM2_LOCK)
#   ./demo.sh unlock [KEY]           unlock via a follower
#   ./demo.sh get    [KEY]           read it from a follower as YAML (linearizable)
#   ./demo.sh join   [KEY]           join a pool lock      (default KEY: ROLLARCOASTER_A)
#   ./demo.sh kill-leader            crash the leader pod (force-delete; Kubernetes restarts it on the same node)
#   ./demo.sh kill-node              power off the Kubernetes node hosting the leader (a worker only)
#   ./demo.sh restore-nodes          start every stopped Kubernetes node again
#   ./demo.sh open                   open Jaeger and the Grafana dashboard in the browser
#   ./demo.sh reset                  wipe all Raft data and start a fresh cluster (term 1, no locks)
#
# Environment (all optional):
#   DISLOCK_PROFILE   minikube profile, also the kubectl context      (default: dislock)
#   MINIKUBE_NODES    Kubernetes nodes                                 (default: 3)
#   MINIKUBE_CPUS     CPUs per node                                    (default: 2)
#   MINIKUBE_MEMORY   memory per node                                  (default: 3g)
#   MINIKUBE_ARGS     extra arguments for `minikube start`, e.g. "--driver=docker"
set -euo pipefail
cd "$(dirname "$0")"

PROFILE=${DISLOCK_PROFILE:-dislock}
NODES=(dislock-0 dislock-1 dislock-2)

mk() { minikube -p "$PROFILE" "$@"; }
kc() { kubectl --context "$PROFILE" "$@"; }
minikube_ip() { mk ip; }
port() { echo $((30081 + ${1#dislock-})); }
url() { echo "http://$IP:$(port "$1")"; }

usage() { sed -n '2,25p' "$0" | sed 's/^# \{0,1\}//'; }

# ------------------------------------------------------------------------------------------------ cluster lifecycle

up() {
  if ! command -v java >/dev/null 2>&1 && [ -d "$HOME/.sdkman/candidates/java/current" ]; then
    export JAVA_HOME="$HOME/.sdkman/candidates/java/current" PATH="$HOME/.sdkman/candidates/java/current/bin:$PATH"
  fi

  if ! mk status >/dev/null 2>&1; then
    echo "==> starting minikube profile '$PROFILE' (${MINIKUBE_NODES:-3} nodes)"
    # shellcheck disable=SC2086  # MINIKUBE_ARGS is meant to be word-split
    minikube start -p "$PROFILE" --nodes "${MINIKUBE_NODES:-3}" \
      --cpus "${MINIKUBE_CPUS:-2}" --memory "${MINIKUBE_MEMORY:-3g}" ${MINIKUBE_ARGS:-}
  fi

  # The default hostpath provisioner is not multi-node aware. local-path creates each volume on the node where its pod
  # was first scheduled and pins the pod to that node, so a restarted Raft member finds its log again.
  mk addons enable storage-provisioner-rancher >/dev/null

  echo "==> building the application and its image (on every minikube node)"
  ./mvnw -B -q package -DskipTests
  mk image build --all -t dislock:dev -f src/main/docker/Dockerfile.jvm . >/dev/null

  echo "==> Prometheus + Grafana"
  helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null 2>&1 || true
  helm upgrade --install monitoring prometheus-community/kube-prometheus-stack --version 94.5.0 \
    --kube-context "$PROFILE" -n monitoring --create-namespace -f k8s/kube-prometheus-stack-values.yaml \
    --wait --timeout 10m >/dev/null

  echo "==> Jaeger and the dislock cluster"
  kc create namespace dislock --dry-run=client -o yaml | kc apply -f - >/dev/null
  kc -n dislock get secret dislock-raft >/dev/null 2>&1 \
    || kc -n dislock create secret generic dislock-raft --from-literal=secret="$(openssl rand -hex 16)" >/dev/null
  kc -n dislock create configmap dislock-dashboard --from-file=compose/grafana/dashboards/dislock.json \
    --dry-run=client -o yaml | kc label --local -f - grafana_dashboard=1 -o yaml | kc apply -f - >/dev/null
  kc apply -f k8s/jaeger.yaml -f k8s/dislock.yaml -f k8s/monitoring.yaml >/dev/null
  kc -n dislock rollout restart deploy/jaeger sts/dislock >/dev/null   # pick up the rebuilt image and config
  kc -n dislock rollout status deploy/jaeger --timeout=180s >/dev/null
  kc -n dislock rollout status sts/dislock --timeout=300s >/dev/null

  IP=$(minikube_ip)
  pods
  cat <<EOF

dislock     any node  http://$IP:30080      dislock-0 :30081   dislock-1 :30082   dislock-2 :30083
Jaeger      http://$IP:30686
Grafana     http://$IP:30300/d/dislock-raft   (anonymous read-only; admin / dislock)
Prometheus  http://$IP:30090

Next: ./demo.sh watch   (and ./demo.sh help)
EOF
}

down() { mk delete; }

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

node_of() {  # POD: the Kubernetes node it is scheduled on
  kc -n dislock get pod "$1" -o jsonpath='{.spec.nodeName}' 2>/dev/null || true
}

placement() {  # "dislock-0=dislock dislock-1=dislock-m02 ..."
  kc -n dislock get pods -l app=dislock -o jsonpath='{range .items[*]}{.metadata.name}={.spec.nodeName} {end}' 2>/dev/null || true
}

pods() { kc -n dislock get pods -l app=dislock -o wide; echo; kc get nodes; }

status() {
  python3 - "$IP" "$(placement)" <<'EOF'
import json, sys, urllib.request
ip = sys.argv[1]
where = dict(p.split("=", 1) for p in sys.argv[2].split())
print("%-10s %-13s %-9s %5s  %-10s %8s %8s   %s" % ("node", "k8s node", "role", "term", "leader", "commit", "applied",
                                                    "peers (leader's view: matchIndex)"))
for i in range(3):
    node = "dislock-%d" % i
    host = where.get(node, "-")
    try:
        s = json.load(urllib.request.urlopen("http://%s:%d/raft/status" % (ip, 30081 + i), timeout=1))
    except Exception:
        print("%-10s %-13s %s" % (node, host, "DOWN"))
        continue
    peers = "  ".join("%s=%s" % (p["id"], p.get("matchIndex")) for p in s["peers"] if "matchIndex" in p)
    role = s["role"] + (" *" if s["role"] == "LEADER" else "")
    print("%-10s %-13s %-9s %5d  %-10s %8d %8d   %s" % (node, host, role, s["term"], s.get("leaderId") or "-",
                                                       s["commitIndex"], s["lastApplied"], peers))
EOF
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
    if l.lower().startswith(("x-dislock-node", "etag", "location")): print("  ", l)
print(body)'
}

# ------------------------------------------------------------------------------------------------ commands

cmd=${1:-help}
case "$cmd" in
  up|down|help|-h|--help) ;;
  *) IP=$(minikube_ip) ;;
esac

case "$cmd" in
  up) up ;;
  down) down ;;
  status) status ;;
  watch) while true; do clear; date +%T; status; sleep 1; done ;;
  pods) pods ;;
  seed)
    f=$(follower)
    for s in sample_singleSimple_lock_2.yaml sample_singleSimple_lock_1.yaml sample_pool_lock_1.yaml; do
      code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT "$(url "$f")/locks/$(awk '/key:/{print $2; exit}' "$s")" \
        -H 'Content-Type: application/yaml' --data-binary @"$s")
      echo "$s → $code (via $f)"
    done ;;
  lock) show POST "/locks/${2:-STORE_ITEM2_LOCK}/lock" -H "Idempotency-Key: $(uuidgen)" ;;
  unlock) show POST "/locks/${2:-STORE_ITEM2_LOCK}/unlock" -H "Idempotency-Key: $(uuidgen)" ;;
  get) show GET "/locks/${2:-STORE_ITEM2_LOCK}" -H 'Accept: application/yaml' ;;
  join) show POST "/locks/${2:-ROLLARCOASTER_A}/pool" ;;
  kill-leader)
    l=$(leader); [ -n "$l" ] || { echo "no leader right now"; exit 1; }
    echo "killing the leader $l (on $(node_of "$l")) at $(date +%T)"
    kc -n dislock delete pod "$l" --grace-period=0 --force 2>/dev/null ;;
  kill-node)
    l=$(leader); [ -n "$l" ] || { echo "no leader right now"; exit 1; }
    n=$(node_of "$l")
    if [ "$n" = "$PROFILE" ]; then  # the primary control plane: stopping it takes the API server and NodePorts down
      echo "the leader $l runs on the control-plane node $n; use ./demo.sh kill-leader, or kill-leader until it moves"
      exit 1
    fi
    echo "powering off $n (hosting the leader $l) at $(date +%T)"
    mk node stop "$n" ;;
  restore-nodes)
    for n in $(kc get nodes -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' \
                 | awk '$2 != "True" {print $1}'); do
      echo "starting $n"; mk node start "$n"
    done ;;
  open)
    open "http://$IP:30686/search?service=$(follower)"
    open "http://$IP:30300/d/dislock-raft?refresh=5s" ;;
  reset)
    kc -n dislock delete sts dislock --cascade=foreground --wait=true >/dev/null
    kc -n dislock delete pvc data-dislock-0 data-dislock-1 data-dislock-2 --ignore-not-found --wait=true >/dev/null
    kc apply -f k8s/dislock.yaml >/dev/null
    kc -n dislock rollout status sts/dislock --timeout=300s >/dev/null
    sleep 3; status ;;
  *) usage ;;
esac
