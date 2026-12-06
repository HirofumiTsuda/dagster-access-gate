# Threat model: dagster-access-gate

Status: written on 2026-12-01 from `design.md`, before the code, and cut down to **what the gate itself can stop**. Most of it is
built now. The last column was brought up to date for some rows when they were built ("built"), **not for all of them**: a row that
says "design" can be built, and `design.md` says what is. **open** = not decided. **unverified** = believed, not tried.

## What is protected

1. The **record** of who ran what is correct and has no hole in it (the first purpose).
2. In `enforce`: a user cannot run a mutation that their role does not allow.
3. The record does not hold what Dagster does not already hold: `variables` are never logged as they are. The run
   config of a launch and an error message **are** recorded (decided 2026-12-03), because Dagster keeps and shows
   them too; keeping a secret out of them is a matter of operation.

## Who attacks

A **user who is logged in** and who wants to do something that is not recorded, or not allowed (or a
script that does it by accident). The login (ALB, proxy) and the IdP are trusted.

## Threats the gate handles

Status: **design** = decided in `design.md`; **open** = to decide.

### Who the user is

No source believes an unsigned header (`trusted-headers` was left out of `design.md`), so a forged header cannot
name a user: a name in the record comes from a token that was verified.

| # | Path | Effect | What stops it | Test | Status |
|---|---|---|---|---|---|
| T1 | A forged or altered identity token | another person's name in the record | signature check; `alg` from an allow list (`none` and HS* refused); `iss`, `aud`, `exp` (small leeway) | unit, one token per fault; through a real webserver | design (built 2026-12-03) |
| T2 | `alb`: a token of another load balancer or environment | the same | `signer` must be the configured ARN | unit | design |
| T3 | `alb`: the `kid` of the header builds the URL of the public key | a crafted `kid` can steer the request | `kid` must match the UUID shape; the host is fixed to the region's endpoint; no redirect | unit: `../`, `@`, long, empty | open |
| T4 | Unknown `kid` on every request | load on the key endpoint | cache by `kid`, rate-limited refresh, negative cache | unit | design |
| T5 | No identity | an action that cannot be attributed | 401, always (no option); only `/health` is open; the refusal is recorded without a name; nothing of the request is read or passed on | unit; through a real webserver | design (built 2026-12-03) |
| T6 | A token or a WebSocket outlives its time | actions after the end of a session | `exp` checked on every HTTP request (built 2026-12-03); a longest life for a WebSocket | integration | open (the WebSocket) |

### How a request is read

| # | Path | Effect | What stops it | Test | Status |
|---|---|---|---|---|---|
| T7 | `POST /graphql?query=…` with `Content-Type: text/plain` and a harmless JSON body | the mutation is not seen (**tried on Dagster: it is run**) | read where the server reads: same decision tree, same substring match, same Starlette classes | the **oracle** (Dagster's own `graphql_http_endpoint`) on a corpus; any difference fails | design |
| T8 | Repeated `query` parameters or JSON keys; `GET`; a list | the gate reads one thing, the server another | same classes; a list is refused; **open:** does the server run a mutation sent by `GET` | oracle corpus | design / open |
| T9 | The mutation hides behind an alias, a fragment, an inline fragment, a second operation | not seen, or the wrong one counted | the AST is walked; `operationName` selects; with no name every operation counts | unit | design (sketched, unrun) |
| T10 | A different `graphql-core` than the server's | the same | pinned to the range Dagster needs; CI installs the newest Dagster and fails on a conflict | CI | design |
| T11 | A query that cannot be read | `audit-only`: passed and recorded `unreadable`; `enforce`: refused | the rule in `design.md` | unit | design |
| T12 | A mutation over the WebSocket | not run on Dagster 1.13.31 (tried) | rests on graphql-core; watched by a test on every supported version | integration | design |
| T13 | The REST posts `/report_asset_*` | an action that is not GraphQL | audited by route and asset key | integration | design |
| T14 | A new Dagster changes how a request is read, or adds a mutation | a hole appears silently | hash of `graphql_http_endpoint` per version; the table-completeness test; on a schedule | CI | design |

### What the record says

| # | Path | Effect | What stops it | Test | Status |
|---|---|---|---|---|---|
| T15 | **Log injection:** a user's text holds a newline, a quote, a fake field | a **forged line** | every line is built with a JSON serializer, never by concatenation; ASCII only; long values are cut and **the whole value is kept in `overflow` lines**; a line is bounded by its written length | unit: hostile strings | design (built, 2026-12-03) |
| T16 | The response is not read (compression, streaming, too large) | no run id in the line | `Accept-Encoding: identity` upstream; limit 1 MB; recorded as `response_too_large` / `unreadable`; time and request id still allow a join by hand | unit, integration | design (built 2026-12-03; tried on 1.13.31) |
| T17 | The run id is taken from the wrong place (alias, two mutations, a partial failure) | a person is tied to the wrong run | results are looked up by the alias the query used; an error with a path belongs to the mutation it names | unit | design (built 2026-12-03) |
| T18 | A secret in the record (`variables`, the run config, an error message) | the secret is kept as long as the log | `variables` and bodies are never logged as they are (only the listed targets, `detail` and the run config of a launch). The run config and the error message **are** kept whole: Dagster stores the run config in its database and shows it, so not writing a password in it is a matter of operation (README: one line, and `record_run_config` turns the run config off) | unit | design (decided 2026-12-03) |

### The gate itself

| # | Path | Effect | What stops it | Test | Status |
|---|---|---|---|---|---|
| T19 | A huge body, a deeply nested query, many different queries, a slow client | slow or out of memory | limits on the size, the depth, the cache; timeouts | unit, load | open (the values) |
| T20 | An unsafe configuration (no `aud`, a wrong ARN) | the threats above come back | the gate refuses to start with an unsafe combination | unit | open |

## Not the gate's job (the README says it, nothing more)

- **Reaching Dagster without the gate** (another pod, a security group that is too open): the webserver
  listens on the loopback only and the target accepts the load balancer only. The gate cannot check it.
- **`kubectl port-forward` and `kubectl exec` to the webserver's port:** not through the gate, so nothing is
  recorded. A port-forward enters the pod's network namespace and connects to `localhost`, so a loopback-only
  webserver is reachable by it, and a NetworkPolicy does not stop it (**unverified**: no cluster here). Whoever
  can do it holds `pods/portforward` or `pods/exec`, an administrator who can do anything in the pod. What
  covers it: the RBAC of those two verbs, and the Kubernetes audit log (a policy that records `pods/portforward`
  and `pods/exec`, **unverified**). RBAC only adds, it cannot deny: `cluster-admin` and a wildcard
  (`resources: ["*"]`, `pods/*`) pass, so the grants have to be counted. The same goes for the other ways
  through the API server to the webserver: `pods/proxy`, `services/proxy` and `pods/ephemeralcontainers`
  (`kubectl debug`) (**unverified**: not tried here). Someone on the node (the container runtime) is outside
  the RBAC and outside this document. dagster-authkit puts the login in the webserver's own process (its README and its
  `api/routes.py`: a login page, a password form, sessions), so a session login there should be on every path,
  at the price of patching Dagster's internals (**unverified**: not run; its `proxy` mode trusts a login in
  front, and the README does not say what a port-forward does). **open:** a webserver on a Unix
  socket that only the gate can reach (does `dagster-webserver` support it? **unverified**).
- **Actions outside the webserver** (daemon, `dagster` CLI, `kubectl exec`): not seen.
- **The gate is in the path:** when it is down, the UI is down.
- **After stdout** (Fluent Bit, ClickHouse): loss when the collector is down, changing or deleting lines,
  a man in the middle. Recommended in the README: an INSERT-only ClickHouse user for Fluent Bit,
  read-only users for readers, TLS, a second copy in object storage with object lock, the Fluent Bit
  config in Git. **Proving that a record was not changed is out of v1.**
- **Retention and who can read** (the record holds email addresses): the deployer's, with `TTL` and grants.
- **A stolen session or token:** the record names the owner of the token.
- **Dependencies and the image:** the usual care (pinned versions, lock file, small base image,
  non-root, a scan in CI), nothing special.

## To decide

1. T3: the check of `kid`.
2. T6: the longest life of a WebSocket; `exp` on every HTTP request.
3. T8: does the server run a mutation sent by `GET` (to be tried before anything depends on it).
4. T19: the limits (the values of the size of a body, the depth, the cache).
5. T20: which configurations the gate refuses to start with.
