#!/usr/bin/env bash
# Starts the example and checks what it claims: the webserver can be reached through the gate only,
# each role can do what it may and no more, and the audit lines say who did what.
# Usage: examples/compose/check.sh
set -euo pipefail

cd "$(dirname "$0")"
GATE=http://127.0.0.1:8080
IDP=http://127.0.0.1:9000
trap 'docker compose logs --no-log-prefix gate > /tmp/gate-compose.log 2>&1 || true; docker compose down -v >/dev/null 2>&1 || true' EXIT

fail() { echo "FAIL: $*" >&2; docker compose logs --no-color 2>&1 | tail -n 40 >&2 || true; exit 1; }

docker compose up -d --build --wait --wait-timeout 240 >/dev/null 2>&1 || fail "the example did not come up healthy"

token() { curl -fsS "$IDP/token/$1"; }
graphql() { # role, query -> "status body"
  curl -s -o /tmp/gate-body -w '%{http_code}' -H "Authorization: Bearer $(token "$1")" \
    -H 'Content-Type: application/json' -d "$(python3 -c 'import json,sys; print(json.dumps({"query": sys.argv[1]}))' "$2")" "$GATE/graphql"
}
LAUNCH='mutation { launchRun(executionParams: {selector: {repositoryLocationName: "job.py", repositoryName: "__repository__", jobName: "hello_job"}, runConfigData: {}}) { __typename } }'
RELOAD='mutation { reloadWorkspace { __typename } }'
expect() { # label, wanted, got
  [ "$2" = "$3" ] || fail "$1: wanted $2, got $3 ($(head -c 200 /tmp/gate-body))"; echo "ok: $1 -> $3"
}

# 1. the webserver is reached through the gate only: no port of it is published, and the gate publishes 8080 alone
published="$(docker compose ps --format '{{.Service}}:{{.Publishers}}' | grep -E '^(webserver):' || true)"
case "$published" in *"->"*) fail "the webserver publishes a port: $published";; esac
gate_ports="$(docker inspect -f '{{range $p, $_ := .NetworkSettings.Ports}}{{$p}} {{end}}' "$(docker compose ps -q gate)")"
[ "$(echo "$gate_ports" | xargs)" = "8080/tcp" ] || fail "the gate publishes more than 8080: $gate_ports"
echo "ok: only the gate publishes a port (8080)"

# ... and a container on the same network cannot reach the webserver either: 3000 is not open on the address of the gate
reach() { docker compose exec -T idp python -c "import sys, urllib.request as u
try:
    u.urlopen('http://gate:$1$2', timeout=3)
except Exception as e:
    sys.exit(1 if 'refused' in str(e) or 'timed out' in str(e) or 'unreachable' in str(e) else 0)"; }
reach 8080 /health || fail "a container on the network cannot reach the gate on 8080"
if reach 3000 /server_info; then fail "a container on the network reaches the webserver on 3000 without the gate"; fi
echo "ok: from another container, the gate answers on 8080 and nothing answers on 3000"

# ... and the gate runs with no more than it needs: read-only, no capabilities, no new privileges, not root
gate_id="$(docker compose ps -q gate)"
[ "$(docker inspect -f '{{.HostConfig.ReadonlyRootfs}}' "$gate_id")" = true ] || fail "the gate has a writable file system"
[ "$(docker inspect -f '{{.HostConfig.CapDrop}}' "$gate_id")" = "[ALL]" ] || fail "the gate keeps capabilities"
[[ "$(docker inspect -f '{{.HostConfig.SecurityOpt}}' "$gate_id")" == *no-new-privileges* ]] || fail "the gate can gain privileges"
[ "$(docker exec "$gate_id" id -u)" != 0 ] || fail "the gate runs as root"
echo "ok: the gate is read-only, has no capabilities and no new privileges, and does not run as root"

# 2. no token, no entry
expect "no token" 401 "$(curl -s -o /tmp/gate-body -w '%{http_code}' "$GATE/graphql")"

# 3. each role
expect "viewer reads" 200 "$(graphql viewer '{ version }')"
expect "somebody in no group is refused even to read" 403 "$(graphql nobody '{ version }')"
expect "viewer cannot launch" 403 "$(graphql viewer "$LAUNCH")"
expect "launcher launches" 200 "$(graphql launcher "$LAUNCH")"
grep -q LaunchRunSuccess /tmp/gate-body || fail "the launch did not succeed: $(head -c 300 /tmp/gate-body)"
expect "launcher cannot reload the workspace" 403 "$(graphql launcher "$RELOAD")"
expect "editor reloads the workspace" 200 "$(graphql editor "$RELOAD")"
# A page on another site can make a browser send these with no preflight, and Dagster runs them (tried on 1.13.31).
simple() { # method, content type: the mutation in the URL, as a role that is allowed to run it
  curl -s -o /tmp/gate-body -w '%{http_code}' -G -X "$1" -H "Authorization: Bearer $(token editor)" -H "Content-Type: $2" \
    --data-urlencode "query=$RELOAD" "$GATE/graphql"
}
expect "a mutation sent by GET is refused, even for an editor" 405 "$(simple GET text/plain)"
expect "a mutation in a POST of text/plain is refused, even for an editor" 415 "$(simple POST text/plain)"

# 4. the lines
sleep 1
docker compose logs --no-log-prefix gate 2>/dev/null | grep '^{' > /tmp/gate-lines.json
python3 - <<'PY' || fail "the audit lines are not what the example says"
import json
lines = [json.loads(l) for l in open("/tmp/gate-lines.json")]
def has(**want):
    return any(all(l.get(k) == v for k, v in want.items()) for l in lines)
assert has(event_type="unauthenticated", reason="no_token"), "no line for the request with no token"
assert has(event_type="refused", sub="viewer@example.com", operation="launchRun", role="VIEWER", required_role="LAUNCHER", http_status=403)
assert has(event_type="mutation", sub="launcher@example.com", operation="launchRun", outcome="success", role="LAUNCHER", allowed=True)
assert has(event_type="refused", sub="launcher@example.com", operation="reloadWorkspace", required_role="EDITOR")
assert has(event_type="mutation", sub="editor@example.com", operation="reloadWorkspace", outcome="success")
assert not any("Bearer" in json.dumps(l) or "eyJ" in json.dumps(l) for l in lines), "a token is in a line"
print("ok: the audit lines say who did what, and none holds a token")
PY
echo "ok: the example does what the README says"
