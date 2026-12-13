#!/usr/bin/env bash
# Deploys the API to a local Kubernetes node, tests it and saves the evidence.
# Usage: bash kubernetes/deploy.sh [dev|standard]
# Needs the demo stack of that profile running, and these local images:
#   rancher/k3s:v1.37.3-k3s1  rancher/mirrored-pause:3.10.2  cdr-api:0.1.0
# Evidence: reports/evidence/<time>-kubernetes/  Exit code: 0 only if every check passes.
# Remove everything: docker rm -f cdr-kubernetes-k3s-1 && docker volume rm cdr-kubernetes_k3s-data
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/../config/profile.sh"
load_profile "${1:-standard}"
cd -- "$project_root"
stack="$(profile_value CDR_COMPOSE_PROJECT)"
export DEMO_NETWORK="${stack}_demo"
port="${K8S_API_PORT:-30080}"
k3s=cdr-kubernetes-k3s-1
run="reports/evidence/$(date -u +%Y%m%dT%H%M%SZ)-kubernetes"
mkdir -p -- "$run"
exec > >(tee "$run/deploy.log") 2>&1

failed=0
check() {
    local result=PASS
    if [[ "$2" != "$3" ]]; then result=FAIL; failed=1; fi
    printf '%s  %s (expected %s, got %s)\n' "$result" "$1" "$2" "$3"
    printf '%s\t%s\t%s\n' "$(date -u +%FT%TZ)" "$result" "$1: $3" >> "$run/results.tsv"
}
kube() { docker exec -i "$k3s" kubectl "$@"; }
get() { curl -fsS --max-time 15 "http://127.0.0.1:$1"; }
ready() { kube -n cdr get deployment cdr-api -o 'jsonpath={.status.readyReplicas}'; }
# State of the cluster, also saved when a step fails.
save_state() {
    kube get nodes -o wide > "$run/nodes.txt" || true
    kube -n cdr get deployment,pod,service -o wide > "$run/status.txt" || true
    kube -n cdr describe pod > "$run/describe-pods.txt" || true
    kube -n cdr get events --sort-by=.lastTimestamp > "$run/events.txt" || true
    kube -n cdr logs -l app=cdr-api --prefix --tail=60 > "$run/pod-logs.txt" || true
}
trap 'save_state 2>/dev/null; echo "FAILED at line $LINENO, see $run"' ERR

for image in rancher/k3s:v1.37.3-k3s1 rancher/mirrored-pause:3.10.2 cdr-api:0.1.0; do
    docker image inspect "$image" >/dev/null 2>&1 || { echo "Missing image: $image"; exit 2; }
done
clickhouse_ip="$(docker inspect -f "{{(index .NetworkSettings.Networks \"$DEMO_NETWORK\").IPAddress}}" "${stack}-clickhouse-1")"
[[ "$clickhouse_ip" =~ ^[0-9.]+$ ]] || { echo "ClickHouse of $stack is not running"; exit 2; }

docker compose -f kubernetes/compose.yaml up -d --wait --pull never
for image in rancher/mirrored-pause:3.10.2 cdr-api:0.1.0; do
    docker save --platform linux/amd64 "$image" | docker exec -i "$k3s" ctr -n k8s.io images import -
done

# Start from an empty namespace. The Secret goes through stdin, never through a command line.
kube delete namespace cdr --ignore-not-found
kube create namespace cdr
reader_password="$(sed -n 's/^DEMO_READER_PASSWORD=//p' output-sink/demo/.env.demo)"
kube -n cdr apply -f - <<YAML
apiVersion: v1
kind: ConfigMap
metadata: {name: cdr-api}
data:
  CLICKHOUSE_URL: "http://$clickhouse_ip:8123"
  CLICKHOUSE_USER: cdr_demo_reader
---
apiVersion: v1
kind: Secret
metadata: {name: cdr-api}
stringData:
  CLICKHOUSE_PASSWORD: "$reader_password"
YAML
kube -n cdr apply -f - < kubernetes/api.yaml
kube -n cdr rollout status deployment/cdr-api --timeout=180s
check "ready pods" 2 "$(ready)"

# The same question to the pods and to the Compose API must give the same answer.
get "$port/health" > "$run/api-health.json"
check "health" '{"status": "ok", "clickhouse": "ok"}' "$(cat "$run/api-health.json")"
get "$port/alerts" > "$run/api-alerts.json"
get "$(profile_value DEMO_API_PORT)/alerts" > "$run/compose-alerts.json"
check "alerts equal the Compose API" same "$(cmp -s "$run/api-alerts.json" "$run/compose-alerts.json" && echo same || echo different)"
check "alert windows" 8 "$(python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1]))["count"])' "$run/api-alerts.json")"

# Self-healing: delete one pod while requests continue.
victim="$(kube -n cdr get pod -l app=cdr-api -o 'jsonpath={.items[0].metadata.name}')"
echo "deleting $victim"
kube -n cdr delete pod "$victim" --wait=false
answered=0
for _ in $(seq 20); do
    if get "$port/health" >/dev/null; then answered=$((answered + 1)); fi
    sleep 0.5
done
check "requests answered while a pod was deleted" 20 "$answered"
kube -n cdr wait --for=delete "pod/$victim" --timeout=60s || true
kube -n cdr rollout status deployment/cdr-api --timeout=120s
check "ready pods after the deletion" 2 "$(ready)"

save_state
cat "$run/nodes.txt" "$run/status.txt"
echo "Evidence: $run"
if (( failed )); then echo "RESULT: FAILED"; exit 1; fi
echo "RESULT: PASSED"
