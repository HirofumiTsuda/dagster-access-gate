#!/usr/bin/env bash
# Starts the image the way an operator would and checks what an operator relies on.
# Usage: scripts/check-image.sh IMAGE
set -euo pipefail

image="${1:?usage: check-image.sh IMAGE}"
work="$(mktemp -d)"
name="gate-check-$$"
trap 'docker rm -f "$name" >/dev/null 2>&1 || true; rm -rf "$work"' EXIT

fail() { echo "FAIL: $*" >&2; docker logs "$name" >&2 || true; exit 1; }

# A public key for the gate to trust. Nothing signs a token here: the point is to start.
openssl ecparam -name prime256v1 -genkey -noout -out "$work/private.pem"
openssl ec -in "$work/private.pem" -pubout -out "$work/public.pem" 2>/dev/null
chmod 644 "$work/public.pem"

# A read-only file system and no capabilities: the gate needs neither, and a sidecar should not hold them.
docker run -d --name "$name" --read-only --cap-drop ALL --security-opt no-new-privileges \
  -p 127.0.0.1::8080 \
  -v "$work/public.pem:/keys/public.pem:ro" \
  -e DAGSTER_ACCESS_GATE_UPSTREAM=http://127.0.0.1:3000 \
  -e DAGSTER_ACCESS_GATE_JWT_KEY_FILE=/keys/public.pem \
  -e DAGSTER_ACCESS_GATE_JWT_ISSUERS=https://idp.example.com \
  -e DAGSTER_ACCESS_GATE_JWT_AUDIENCES=dagster-access-gate \
  "$image" >/dev/null

port="$(docker port "$name" 8080/tcp | head -n1 | sed 's/.*://')"
for _ in $(seq 1 30); do
  if [ "$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$port/health" || true)" = 200 ]; then break; fi
  sleep 1
done
[ "$(curl -s "http://127.0.0.1:$port/health")" = ok ] || fail "GET /health did not answer ok"

user="$(docker inspect -f '{{.Config.User}}' "$image")"
case "$user" in ""|0|root|0:*|root:*) fail "the image runs as root (User='$user')";; esac

# pip is not in the image: the gate does not use it, and it brings libraries of its own (msgpack, urllib3) that a
# scan of a public image reports
# (the system python, by its path: the python that is first in the PATH belongs to the virtual environment of the gate,
# which has no pip whatever the image does)
if docker run --rm --entrypoint /usr/local/bin/python "$image" -m pip --version >/dev/null 2>&1; then
  fail "pip is in the image"
fi

# A request with no token is refused, and the refusal is one JSON line on stdout.
status="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$port/graphql")"
[ "$status" = 401 ] || fail "a request with no token answered $status, not 401"
sleep 1
line="$(docker logs "$name" 2>/dev/null | tail -n1)"
echo "$line" | python3 -c '
import json, sys
d = json.loads(sys.stdin.read())
assert d["event_type"] == "unauthenticated" and d["reason"] == "no_token" and d["sub"] is None, d
' || fail "stdout did not hold the unauthenticated line: $line"

# The gate does not start with no identity configured: a gate that lets everybody in is worse than none.
if docker run --rm --read-only -e DAGSTER_ACCESS_GATE_UPSTREAM=http://127.0.0.1:3000 "$image" >/dev/null 2>&1; then
  fail "the gate started with no identity configured"
fi
echo "ok: $image answers /health, runs as '$user', has no pip, refuses with a JSON line, and will not start with no identity"
