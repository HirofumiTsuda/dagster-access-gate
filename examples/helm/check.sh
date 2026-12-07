#!/usr/bin/env bash
# Puts the gate with the OFFICIAL Dagster chart in a kind cluster of its own, and checks what the README of the example
# says: the roles work through the gate, and no other pod reaches the webserver without it (the NetworkPolicy is what
# stops it, so the check also deletes the policy and sees it open).
#
# Usage: examples/helm/check.sh front      the gate as a Deployment in front of the Service of the chart
#        examples/helm/check.sh sidecar    the gate as a second container in the pod of the webserver
# (needs docker, kind, kubectl, helm, uv, openssl)
set -euo pipefail

mode="${1:?usage: check.sh front|sidecar}"
cd "$(dirname "$0")"
HERE="$PWD"
ROOT="$(cd ../.. && pwd)"
CHART_VERSION=1.13.31
CLUSTER="gate-helm-$mode"

case "$mode" in
  front)
    MANIFEST=front/gate.yaml
    VALUES=(-f values.yaml)
    GATE_SERVICE=dagster-access-gate
    POLICY=dagster-webserver-only-from-the-gate
    LOGS=(-l app.kubernetes.io/name=dagster-access-gate)
    CONTAINERS_READY="true"       # the pod of the webserver has one container
    RESTARTS="0"
    ;;
  sidecar)
    MANIFEST=sidecar/gate.yaml
    VALUES=(-f values.yaml -f sidecar/values.yaml)
    GATE_SERVICE=dagster-gate
    POLICY=dagster-webserver-only-the-gate
    LOGS=(deploy/dagster-dagster-webserver -c gate)
    CONTAINERS_READY="true true"  # the webserver and the gate
    RESTARTS="0 0"
    ;;
  *) echo "usage: check.sh front|sidecar" >&2; exit 2;;
esac

WORK="$(mktemp -d)"
export KUBECONFIG="$WORK/kubeconfig"   # the cluster of this script only: the kubeconfig of the user is not touched
PF_PID=""
trap '[ -n "$PF_PID" ] && kill "$PF_PID" 2>/dev/null; kubectl logs "${LOGS[@]}" --tail=-1 > "/tmp/gate-helm-$mode.log" 2>&1 || true; kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true; rm -rf "$WORK"' EXIT

fail() {
  echo "FAIL: $*" >&2
  kubectl get pods -A 2>&1 | tail -n 25 >&2 || true
  # What a person needs to see: why a pod that is not ready is not (its logs, also of the container that crashed, and its events).
  for pod in $(kubectl get pods -o jsonpath='{range .items[?(@.status.phase!="Succeeded")]}{.metadata.name}{"\n"}{end}' 2>/dev/null); do
    ready="$(kubectl get pod "$pod" -o jsonpath='{.status.containerStatuses[*].ready}' 2>/dev/null)"
    case "$ready" in *false*)
      echo "---- $pod (not ready) ----" >&2
      kubectl logs "$pod" --all-containers --tail=25 >&2 2>&1 || true
      kubectl logs "$pod" --all-containers --previous --tail=25 >&2 2>&1 || true
      kubectl describe pod "$pod" 2>&1 | sed -n '/^Events:/,$p' | tail -n 12 >&2 || true;;
    esac
  done
  exit 1
}
ok() { echo "ok: $*"; }

# 1. the images, a cluster, and the public key of the mock identity provider
docker build -q -t dagster-access-gate:example "$ROOT" >/dev/null || fail "the image of the gate did not build"
docker build -q -t helm-example-code:local "$HERE/code" >/dev/null || fail "the image of the code location did not build"
kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
kind create cluster --name "$CLUSTER" --wait 180s >/dev/null 2>&1 || fail "the cluster did not start"
for image in dagster-access-gate:example helm-example-code:local; do
  kind load docker-image "$image" --name "$CLUSTER" >/dev/null 2>&1 || fail "the image $image did not load"
done
FLUENTD=fluent/fluentd:v1.20.1-debian-1.3
# Pulled in the node, and retried (a pull that is cut off once is not a failure of the check). Not `docker pull` and
# `kind load docker-image`: with the image store of containerd that a recent Docker has, a multi-platform image that was pulled
# cannot be saved whole, and the load fails ("did not load" in CI, while it passed on a machine with the old store).
node="$CLUSTER-control-plane"
for attempt in 1 2 3 4 5; do
  docker exec "$node" crictl pull "$FLUENTD" > "$WORK/crictl.out" 2>&1 && break
  echo "crictl pull of fluentd failed (attempt $attempt of 5): $(tail -n 1 "$WORK/crictl.out" | cut -c1-200)" >&2
  sleep $((attempt * 10))
done
# Not `crictl images | grep -q`: grep stops at the first match, the writer can then die of SIGPIPE, and pipefail takes that for a failure.
images=$(docker exec "$node" crictl images 2>/dev/null || true)
grep -q 'fluent/fluentd' <<<"$images" || fail "the image of fluentd is not on the node: $(tail -n 2 "$WORK/crictl.out" | tr '\n' ' ' | cut -c1-300)"
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/private.pem"
openssl ec -in "$WORK/private.pem" -pubout -out "$WORK/public.pem" 2>/dev/null
kubectl create secret generic gate-keys --from-file=public.pem="$WORK/public.pem" >/dev/null

# 2. the official chart (with the gate in its pod, for the sidecar), and then the objects of the gate
helm repo add dagster https://dagster-io.github.io/helm >/dev/null 2>&1 || true
helm repo update dagster >/dev/null 2>&1
helm upgrade --install dagster dagster/dagster --version "$CHART_VERSION" "${VALUES[@]}" --wait --timeout 12m >/dev/null 2>&1 \
  || fail "the chart did not come up"
kubectl apply -f "$MANIFEST" >/dev/null || fail "$MANIFEST did not apply"
if [ "$mode" = front ]; then
  kubectl rollout status deploy/dagster-access-gate --timeout=180s >/dev/null || fail "the gate is not ready"
fi
kubectl rollout status deploy/dagster-dagster-webserver --timeout=180s >/dev/null || fail "the webserver is not ready"
ready="$(kubectl get pod -l component=dagster-webserver -o jsonpath='{.items[0].status.containerStatuses[*].ready}')"
[ "$ready" = "$CONTAINERS_READY" ] || fail "the pod of the webserver does not have the containers ready that it should ($mode): $ready"
ok "[$mode] the chart is up with a code location of its own, and the gate is ready"
# the configuration of examples/fluentd, with the only thing that differs by form: the name of the log file. As a container of
# the pod of the webserver, the file is named after that pod (<pod>_<namespace>_gate-<id>.log), not after the gate.
cp ../fluentd/kubernetes.conf "$WORK/fluent.conf"
if [ "$mode" = sidecar ]; then
  sed -i 's|^  path /var/log/containers/\*dagster-access-gate\*\.log$|  path /var/log/containers/*_gate-*.log|' "$WORK/fluent.conf"
  grep -q '^  path /var/log/containers/\*_gate-\*\.log$' "$WORK/fluent.conf" || fail "the path of the log file was not changed for the sidecar"
fi
kubectl create configmap dagster-audit-fluentd --from-file=fluent.conf="$WORK/fluent.conf" >/dev/null || fail "the configuration of fluentd did not apply"
kubectl apply -f fluentd.yaml >/dev/null || fail "fluentd.yaml did not apply"
kubectl rollout status ds/dagster-audit-fluentd --timeout=180s >/dev/null || fail "fluentd is not ready"
ok "[$mode] fluentd runs on the node"

# 3. through the service of the gate
kubectl port-forward "svc/$GATE_SERVICE" 18080:80 >/dev/null 2>&1 & PF_PID=$!
for _ in $(seq 1 30); do curl -fs http://127.0.0.1:18080/health >/dev/null 2>&1 && break; sleep 1; done
curl -fs http://127.0.0.1:18080/health >/dev/null || fail "the service of the gate does not answer"
GATE=http://127.0.0.1:18080
token() { uv run --no-project --quiet --with "pyjwt[crypto]==2.15.1" python make-token.py "$WORK/private.pem" "$1"; }
graphql() { curl -s -o "$WORK/body" -w '%{http_code}' -H "Authorization: Bearer $(token "$1")" -H 'Content-Type: application/json' \
  -d "$(python3 -c 'import json,sys; print(json.dumps({"query": sys.argv[1]}))' "$2")" "$GATE/graphql"; }
expect() { [ "$2" = "$3" ] || fail "$1: wanted $2, got $3 ($(head -c 200 "$WORK/body"))"; ok "$1 -> $3"; }
RELOAD='mutation { reloadWorkspace { __typename } }'
LAUNCH='mutation { launchRun(executionParams: {selector: {repositoryLocationName: "example", repositoryName: "__repository__", jobName: "hello_job"}, runConfigData: {}}) { __typename ... on PythonError { message } } }'

expect "no token" 401 "$(curl -s -o "$WORK/body" -w '%{http_code}' "$GATE/graphql")"
expect "viewer reads" 200 "$(graphql viewer '{ version }')"
grep -q '"version"' "$WORK/body" || fail "the answer of a read is not Dagster's"
expect "somebody in no group cannot even read" 403 "$(graphql nobody '{ version }')"
expect "viewer cannot launch" 403 "$(graphql viewer "$LAUNCH")"
expect "launcher launches" 200 "$(graphql launcher "$LAUNCH")"
grep -q LaunchRunSuccess "$WORK/body" || fail "the launch did not succeed: $(head -c 300 "$WORK/body")"
expect "viewer cannot reload the workspace" 403 "$(graphql viewer "$RELOAD")"
expect "launcher cannot reload the workspace" 403 "$(graphql launcher "$RELOAD")"
expect "editor reloads the workspace" 200 "$(graphql editor "$RELOAD")"
grep -q Workspace "$WORK/body" || fail "the reload was not answered by Dagster: $(head -c 200 "$WORK/body")"

# 4. no other pod reaches the webserver without the gate
POD_IP="$(kubectl get pod -l component=dagster-webserver -o jsonpath='{.items[0].status.podIP}')"
kubectl run probe --image=docker.io/busybox:1.28 --restart=Never --command -- sleep 3600 >/dev/null
kubectl wait --for=condition=Ready pod/probe --timeout=120s >/dev/null || fail "the probe pod did not start"
reach() { kubectl exec probe -- wget -q -T 4 -O /dev/null "$1" >/dev/null 2>&1; }
reach "http://$GATE_SERVICE:80/health" || fail "another pod cannot reach the gate by its service"
if reach "http://$POD_IP:80/server_info"; then fail "another pod reaches the webserver at the address of the pod, without the gate"; fi
if reach "http://dagster-dagster-webserver:80/server_info"; then fail "another pod reaches the webserver by the service of the chart, without the gate"; fi
ok "[$mode] another pod reaches the gate, and does not reach the webserver (by the address of the pod, nor by the service of the chart)"

# ... and it is the policy that stops it
kubectl delete networkpolicy "$POLICY" >/dev/null
sleep 5
reach "http://$POD_IP:80/server_info" || fail "with no NetworkPolicy the webserver is still not reached: the check proves nothing"
ok "[$mode] without the NetworkPolicy the webserver is reached directly: it is the policy that stops it"
kubectl apply -f "$MANIFEST" >/dev/null

# ... and the policy does not stop the probes of the kubelet: the pod stays ready with the policy on, through more than
# two periods of the readiness probe of the webserver (20 seconds)
sleep 50
state="$(kubectl get pod -l component=dagster-webserver -o jsonpath='{.items[0].status.containerStatuses[*].ready}|{.items[0].status.containerStatuses[*].restartCount}')"
[ "$state" = "$CONTAINERS_READY|$RESTARTS" ] || fail "with the NetworkPolicy the pod is not ready or has restarted: $state"
if reach "http://$POD_IP:80/server_info"; then fail "the policy was not put back"; fi
ok "[$mode] with the NetworkPolicy back on for 50 seconds the pod is still ready, with no restart (the probes of the kubelet pass)"

# 5. the lines that fluentd wrote on the node are the lines that the gate wrote
{
  fluentd_pod="$(kubectl get pod -l app.kubernetes.io/name=dagster-audit-fluentd -o jsonpath='{.items[0].metadata.name}')"
  kubectl logs "${LOGS[@]}" --tail=-1 | grep '^{' > "$WORK/gate.jsonl"
  want="$(grep -c . "$WORK/gate.jsonl")"
  for _ in $(seq 1 60); do
    kubectl exec "$fluentd_pod" -- sh -c 'cat /output/audit*.log 2>/dev/null' > "$WORK/fluentd.jsonl" || true
    [ "$(grep -c . "$WORK/fluentd.jsonl")" -ge "$want" ] && break
    sleep 1
  done
  python3 - "$WORK/gate.jsonl" "$WORK/fluentd.jsonl" <<'PY' || fail "what fluentd wrote on the node is not what the gate wrote"
import json, sys
def load(path): return sorted(json.dumps(json.loads(l), sort_keys=True) for l in open(path) if l.strip())
a, b = load(sys.argv[1]), load(sys.argv[2])
if a != b:
    print(f"the gate wrote {len(a)} lines, fluentd wrote {len(b)}", file=sys.stderr)
    for x in set(a) ^ set(b): print("  differs:", x[:200], file=sys.stderr)
    sys.exit(1)
print(f"ok: the {len(a)} lines of the gate, as the runtime of the node wrote them, come out of fluentd the same, field for field")
PY
}

# 6. the lines
kubectl logs "${LOGS[@]}" --tail=-1 | grep '^{' > "$WORK/lines.json"
python3 - "$WORK/lines.json" <<'PY' || fail "the audit lines are not what the example says"
import json, sys
lines = [json.loads(l) for l in open(sys.argv[1])]
def has(**want):
    return any(all(l.get(k) == v for k, v in want.items()) for l in lines)
assert has(event_type="unauthenticated", reason="no_token")
assert has(event_type="refused", sub="viewer@example.com", operation="launchRun", required_role="LAUNCHER")
assert has(event_type="mutation", sub="launcher@example.com", operation="launchRun", outcome="success", role="LAUNCHER")
assert has(event_type="refused", sub="viewer@example.com", operation="reloadWorkspace", role="VIEWER", required_role="EDITOR", http_status=403)
assert has(event_type="mutation", sub="editor@example.com", operation="reloadWorkspace", outcome="success", role="EDITOR", allowed=True)
assert not any("Bearer" in json.dumps(l) or "eyJ" in json.dumps(l) for l in lines), "a token is in a line"
print("ok: the audit lines say who did what, and none holds a token")
PY
echo "ok: [$mode] the example does what the README says"
