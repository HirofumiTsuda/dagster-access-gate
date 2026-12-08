#!/usr/bin/env bash
# Checks that the two configurations of this directory carry the audit lines of the gate whole: what comes out of Fluent Bit
# is, line for line and field for field, what the gate wrote. The lines are made by the code of the gate (make-lines.py).
# Usage: examples/fluent-bit/check.sh        (needs docker, uv; run `uv sync --group dev` first)
set -euo pipefail

cd "$(dirname "$0")"
HERE="$PWD"
ROOT="$(cd ../.. && pwd)"
FLUENTBIT=fluent/fluent-bit:5.2.1
WORK="$(mktemp -d)"
chmod 777 "$WORK"
# an image pull that is cut off once is not a failure of the check
for attempt in 1 2 3; do docker pull -q "$FLUENTBIT" >/dev/null 2>&1 && break; sleep 5; done
trap 'docker rm -f fluentbit-k8s fluentbit-docker gate-fluentbit >/dev/null 2>&1 || true; rm -rf "$WORK"' EXIT

fail() { echo "FAIL: $*" >&2; for c in fluentbit-k8s fluentbit-docker; do docker logs "$c" 2>&1 | tail -n 15 >&2 || true; done; exit 1; }
ok() { echo "ok: $*"; }

# the lines that the gate really writes (the standard output only: the code of the gate writes its own log on stderr)
(cd "$ROOT" && uv run --no-sync python examples/fluentd/make-lines.py) > "$WORK/lines.jsonl" 2> "$WORK/make-lines.err" \
  || { cat "$WORK/make-lines.err" >&2; fail "make-lines.py failed"; }
python3 - "$WORK/lines.jsonl" <<'PY' || fail "the lines that the gate wrote are not the shapes that this check needs"
import json, sys
lines = [json.loads(l) for l in open(sys.argv[1])]
kinds = {l["event_type"] for l in lines}
assert {"mutation", "refused", "unauthenticated", "overflow"} <= kinds, kinds
assert any(l.get("truncated") for l in lines), "no line was cut"
assert max(len(l) for l in open(sys.argv[1])) <= 13000
print(f"ok: the gate wrote {len(lines)} lines: {sorted(kinds)}; the longest is {max(len(l) for l in open(sys.argv[1]))} characters")
PY

# compares what Fluent Bit wrote with what the gate wrote, as sets of records
same() { # lines.jsonl, output file
  python3 - "$1" "$2" <<'PY'
import json, sys
def load(path): return sorted(json.dumps(json.loads(l), sort_keys=True) for l in open(path) if l.strip())
a, b = load(sys.argv[1]), load(sys.argv[2])
if a != b:
    print(f"gate wrote {len(a)} records, fluent-bit wrote {len(b)}", file=sys.stderr)
    for x in set(a) ^ set(b): print("  differs:", x[:200], file=sys.stderr)
    sys.exit(1)
PY
}
wait_for_lines() { # output directory, how many
  for _ in $(seq 1 40); do
    n="$(find "$1" -type f -name 'audit*.log' -exec cat {} + 2>/dev/null | grep -c . || true)"
    [ "$n" -ge "$2" ] && return 0
    sleep 1
  done
  return 1
}
count="$(grep -c . "$WORK/lines.jsonl")"

# 1. Kubernetes: the log file of a container, in the format of the runtime
mkdir -p "$WORK/containers" "$WORK/out-k8s"; chmod 777 "$WORK/out-k8s"
python3 - "$WORK/lines.jsonl" "$WORK/containers/dagster-access-gate-5b4fc47f88-b2n4x_default_gate-0123456789abcdef.log" <<'PY'
import sys
out = open(sys.argv[2], "w")
n = 0
def stamp():
    global n; n += 1
    return f"2026-12-06T10:00:{n % 60:02d}.123456789+00:00"
out.write(f"{stamp()} stderr F INFO:     Started server process [1]\n")   # the log of the gate: not an audit line
for line in open(sys.argv[1]):
    out.write(f"{stamp()} stdout F {line.rstrip()}\n")
out.write(f"{stamp()} stderr F a warning of the gate, on stderr\n")
# a log line that is JSON too: only the stream says that it is not an audit line
out.write(f'{stamp()} stderr F {{"level":"warning","message":"the log of the gate, as JSON"}}\n')
PY
docker run -d --name fluentbit-k8s --user root \
  -v "$HERE/kubernetes.yaml:/fluent-bit/etc/fluent-bit.yaml:ro" -v "$WORK/containers:/var/log/containers:ro" -v "$WORK/out-k8s:/output" \
  "$FLUENTBIT" -c /fluent-bit/etc/fluent-bit.yaml >/dev/null || fail "fluent-bit did not start"
wait_for_lines "$WORK/out-k8s" "$count" || fail "[kubernetes] fluent-bit did not write the $count lines of the gate"
sleep 2
find "$WORK/out-k8s" -type f -name 'audit*.log' -exec cat {} + > "$WORK/k8s.jsonl"
same "$WORK/lines.jsonl" "$WORK/k8s.jsonl" || fail "[kubernetes] what fluent-bit wrote is not what the gate wrote"
ok "[kubernetes] $count lines in, $count lines out, the same field for field; the lines of stderr are left out"
docker rm -f fluentbit-k8s >/dev/null

# 2. Docker: the fluentd log driver, with the real image of the gate
docker build -q -t dagster-access-gate:fluentbit-check "$ROOT" >/dev/null || fail "the image of the gate did not build"
mkdir -p "$WORK/out-docker"; chmod 777 "$WORK/out-docker"
docker run -d --name fluentbit-docker -p 127.0.0.1:24224:24224 \
  -v "$HERE/docker.yaml:/fluent-bit/etc/fluent-bit.yaml:ro" -v "$WORK/out-docker:/output" "$FLUENTBIT" -c /fluent-bit/etc/fluent-bit.yaml >/dev/null || fail "fluent-bit did not start"
# Not "the port answers": Docker opens a published port before the process in the container listens on it, and a line
# that the log driver sends in that time is lost. Wait for what Fluent Bit itself says.
# The logs go to a variable first: `docker logs | grep -q` can die of SIGPIPE when grep stops at the first match, which pipefail takes for a failure.
running() { local logs; logs=$(docker logs fluentbit-docker 2>&1) || true; grep -q 'listening on 0.0.0.0:24224' <<<"$logs"; }
for _ in $(seq 1 40); do running && break; sleep 1; done
running || fail "fluent-bit did not come up"
openssl ecparam -name prime256v1 -genkey -noout -out "$WORK/private.pem"
openssl ec -in "$WORK/private.pem" -pubout -out "$WORK/public.pem" 2>/dev/null; chmod 644 "$WORK/public.pem"
docker run -d --name gate-fluentbit -p 127.0.0.1:18081:8080 \
  --log-driver fluentd --log-opt fluentd-address=127.0.0.1:24224 --log-opt tag=audit.dagster \
  -v "$WORK/public.pem:/keys/public.pem:ro" \
  -e DAGSTER_ACCESS_GATE_UPSTREAM=http://127.0.0.1:3000 -e DAGSTER_ACCESS_GATE_JWT_KEY_FILE=/keys/public.pem \
  -e DAGSTER_ACCESS_GATE_JWT_ISSUERS=https://idp.example.com -e DAGSTER_ACCESS_GATE_JWT_AUDIENCES=dagster-access-gate \
  dagster-access-gate:fluentbit-check >/dev/null || fail "the gate did not start with the fluentd log driver"
for _ in $(seq 1 30); do curl -fs http://127.0.0.1:18081/health >/dev/null 2>&1 && break; sleep 1; done
# a log line on stderr that is JSON too: it comes through the same driver, and only `source` says that it is not an audit line
docker run --rm --log-driver fluentd --log-opt fluentd-address=127.0.0.1:24224 --log-opt tag=audit.dagster \
  --entrypoint sh dagster-access-gate:fluentbit-check -c 'echo "{\"level\":\"warning\",\"message\":\"json on stderr\"}" >&2' >/dev/null 2>&1 \
  || fail "the container that writes a JSON line on stderr did not run"
[ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18081/graphql)" = 401 ] || fail "the gate did not answer 401 to a request with no token"
wait_for_lines "$WORK/out-docker" 1 || fail "[docker] fluent-bit did not write the line of the gate"
sleep 2
python3 - $(find "$WORK/out-docker" -type f -name 'audit*.log') <<'PY' || fail "[docker] the record is not the line of the gate"
import json, sys
records = [json.loads(l) for f in sys.argv[1:] for l in open(f) if l.strip()]
assert len(records) == 1, f"{len(records)} records, wanted the one line of the gate"
r = records[0]
assert r["event_type"] == "unauthenticated" and r["reason"] == "no_token" and r["sub"] is None, r
assert r["schema_version"] == 1 and r["time"].endswith("Z"), r
for wrapper in ("log", "source", "container_id", "container_name"):
    assert wrapper not in r, f"the wrapper of the log driver is still in the record: {wrapper}"
print("ok: [docker] the line of the gate comes out as it was written, with no wrapper of the log driver")
PY
echo "ok: the two configurations of this directory carry the lines of the gate whole"
