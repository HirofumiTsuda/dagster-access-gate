# Threat model: dagster-access-gate

Status: written on 2026-12-01 from `design.md`, before the code, and cut down to **what the gate itself can stop**; brought up to date
on 2026-12-07 against the code and the tests. **built** = in the code, with the test named in the row. **tried** = also run against a
real `dagster-webserver` 1.13.31. **open** = not decided or not built. **unverified** = believed, not tried. Nothing here has been tried
against a real identity provider or a real ALB.

## What is protected

1. The **record** of who ran what is correct and has no hole in it (the first purpose).
2. In `enforce`: a user cannot run a mutation that their role does not allow (T21 to T24).
3. The record does not hold what Dagster does not already hold: `variables` are never logged as they are. The run
   config of a launch and an error message **are** recorded (decided 2026-12-03), because Dagster keeps and shows
   them too; keeping a secret out of them is a matter of operation.

## Who attacks

A **user who is logged in** and who wants to do something that is not recorded, or not allowed (or a
script that does it by accident). The login (ALB, proxy) and the IdP are trusted.

## Threats the gate handles


### Who the user is

No source believes an unsigned header (`trusted-headers` was left out of `design.md`), so a forged header cannot
name a user: a name in the record comes from a token that was verified.

| # | Path | Effect | What stops it | Test | Status |
|---|---|---|---|---|---|
| T1 | A forged or altered identity token | another person's name in the record | signature check; `alg` from an allow list (`none` and HS* refused); `iss`, `aud`, `exp` (small leeway) | unit, one token per fault (`test_identity.py`); through a real webserver with a mock IdP | built, tried (mock IdP only) |
| T2 | `alb`: a token of another load balancer or environment | the same | `signer` must be the configured ARN, and is checked before the key is fetched | `test_alb.py` | built (2026-12-07); a valid token of the right ALB was accepted on a real ALB (2026-12-08); a token of another load balancer was not tried there |
| T3 | `alb`: the `kid` of the header builds the URL of the public key | a crafted `kid` can steer the request | `kid` must match the UUID shape (checked before anything is fetched); the host is fixed to the region's endpoint; no redirect; the answer is capped and must be a P-256 PEM | `test_alb.py`: `../`, `@`, `?`, `#`, a newline, a full-width digit, long, empty, not text | built (2026-12-07) |
| T4 | Unknown `kid` on every request | load on the key endpoint | `jwt`: keys cached by `kid`, a refresh at most once in 30 s. `alb`: cached by `kid` for 1 h (kept when a refresh fails), an unknown `kid` is not asked again for 30 s, at most 10 fetches a minute, the caches are bounded | `test_identity.py`, `test_alb.py` | built |
| T5 | No identity | an action that cannot be attributed | 401, always (no option); only `/health` is open; the refusal is recorded without a name; nothing of the request is read or passed on | unit; through a real webserver | built, tried |
| T6 | A token or a WebSocket outlives its time | actions after the end of a session | `exp` is checked on every HTTP request; a WebSocket is identified (and, in `enforce`, needs `VIEWER`) when it is opened and **not again**: it has no longest life | integration | built for HTTP; **open** for the WebSocket |

### How a request is read

| # | Path | Effect | What stops it | Test | Status |
|---|---|---|---|---|---|
| T7 | `POST /graphql?query=…` with `Content-Type: text/plain` and a harmless JSON body | the mutation is not seen (**tried on Dagster: it is run**) | read where the server reads: same decision tree, same substring match, same Starlette classes | the **oracle** (Dagster's own `graphql_http_endpoint`) on a corpus; any difference fails (`test_reading_matches_dagster.py`) | built, tried |
| T8 | Repeated `query` parameters or JSON keys; `GET`; a list | the gate reads one thing, the server another | same classes; a list is refused. **A mutation sent by `GET` is run by the webserver** (tried 2026-12-07 on 1.13.31: `terminateRun` by `GET` and by `POST` gave the same answer; the source has no check), so the gate treats it as any mutation | the oracle corpus has `GET` cases; `test_enforce_bypasses.py` | built, tried |
| T9 | The mutation hides behind an alias, a fragment, an inline fragment, a second operation | not seen, or the wrong one counted | the AST is walked; `operationName` selects; with no name every operation counts | `test_analysis.py` | built |
| T10 | A different `graphql-core` than the server's | the same | the range that Dagster needs; `dagster-watch.yml` runs the tests weekly on the oldest supported and the newest Dagster | CI | built |
| T11 | A query that cannot be read | `audit-only`: passed and recorded `unreadable`; `enforce`: refused, with one refusal line | the rule in `design.md` | `test_roles.py`, `test_gate_enforce.py` | built |
| T12 | A mutation over the WebSocket | not run on Dagster 1.13.31 (tried 2026-12-02 and again 2026-12-07: an `error` frame, nothing ran); the webserver speaks legacy `graphql-ws` only | rests on graphql-core; the connection needs an identity and, in `enforce`, `VIEWER` | `test_gate_enforce.py` (the connection); the weekly run on the oldest and the newest Dagster | tried on 1.13.31 only |
| T13 | The REST posts `/report_asset_*` | an action that is not GraphQL | audited by route and asset key (`events.py`) | `test_audit_events.py` | built |
| T14 | A new Dagster changes how a request is read, or adds a mutation | a hole appears silently | hash of `graphql_http_endpoint` per version (`dagster_endpoint_hashes.json`); the table-completeness test; weekly; a mutation that is not in the table needs `ADMIN` | CI | built |

### What the record says

| # | Path | Effect | What stops it | Test | Status |
|---|---|---|---|---|---|
| T15 | **Log injection:** a user's text holds a newline, a quote, a fake field | a **forged line** | every line is built with a JSON serializer, never by concatenation; ASCII only; long values are cut and **the whole value is kept in `overflow` lines**; a line is bounded by its written length | unit: hostile strings | built, tried |
| T16 | The response is not read (compression, streaming, too large) | no run id in the line (1.13.31 did not compress a GraphQL answer for `gzip`, `identity` or a list, tried 2026-12-07) | `Accept-Encoding: identity` upstream; limit 1 MB; recorded as `response_too_large` / `unreadable`; time and request id still allow a join by hand | unit, integration | built, tried |
| T17 | The run id is taken from the wrong place (alias, two mutations, a partial failure) | a person is tied to the wrong run | results are looked up by the alias the query used; an error with a path belongs to the mutation it names | unit | built |
| T18 | A secret in the record (`variables`, the run config, an error message) | the secret is kept as long as the log | `variables` and bodies are never logged as they are (only the listed targets, `detail` and the run config of a launch). The run config and the error message **are** kept whole: Dagster stores the run config in its database and shows it, so not writing a password in it is a matter of operation (README: one line, and `record_run_config` turns the run config off) | unit | built (decided 2026-12-03) |

### The gate itself

| # | Path | Effect | What stops it | Test | Status |
|---|---|---|---|---|---|
| T19 | A huge body, a deeply nested query, a slow client | slow or out of memory | a body over `MAX_REQUEST_BODY` (1 MiB) is a 413 and one that takes over `REQUEST_BODY_TIMEOUT` (30 s) to arrive is a 408, each with a line and not sent on, in `audit-only` too; the length that a request declares is believed only when it is too large, otherwise the body is counted as it comes; a query nested too deeply is `unreadable` (`too_deep`); the answer that is read is capped at 1 MB; the parsed queries are cached with a limit. **No timeout on the answer of the webserver** (a launch can be slow) and none on a WebSocket | `test_request_limits.py`, `test_analysis.py` | built, tried (a real webserver behind uvicorn: 2 MB, chunked and a trickle) |
| T20 | An unsafe configuration (no `aud`, a wrong ARN, the two identity sources mixed) | the threats above come back | the gate does not start without keys, issuers and audiences (`jwt`) or with an ARN that is not that of an application load balancer (`alb`); `JWT_*` keys with `alb`, and `ALB_*` with `jwt`, are refused; in `enforce` it refuses a setting that would give nobody a role, or read no groups | `test_settings.py`, `test_alb_settings.py` | built for these; **open:** others that are not known yet |

### What a role allows (`enforce`)

| # | Path | Effect | What stops it | Test | Status |
|---|---|---|---|---|---|
| T21 | A mutation is sent in a way that the table does not expect (an alias, a fragment, `GET`, `text/plain` with the query in the URL, a second operation) | a user runs what their role does not allow | every mutation of the table, sent four ways, for every role: a refusal (403, a `refused` line, no outcome) unless the role is enough | `test_enforce_bypasses.py`, `test_gate_enforce.py`, `test_refusal_lines.py` | built, tried |
| T22 | A role the user should not have | more than was meant | the highest role of the groups, the users and the default; the groups claim must be a list of strings; a change of group takes effect with the next token, a change of settings with a restart | `test_roles.py` | built; **the roles that Dagster+ does not state are unverified** |
| T23 | A mutation that the table does not list (a new Dagster) | a new action with no role | it needs `ADMIN`; the table-completeness test fails in CI when the installed Dagster has one that is not listed | `test_mutations_table.py` | built |
| T24 | A page on another site makes the browser of a logged-in user send a mutation with no preflight (`GET`, or a `POST` of `text/plain`, a form or none), with the cookies of the login in front of the gate | the user runs a mutation that they did not mean to | in `enforce`, a mutation is refused unless it is a `POST` whose type is exactly `application/json` or `application/graphql` (405 for `GET`, 415 otherwise, a line for each mutation); the type is compared whole, because Dagster searches the header for the words and a browser does not; `ALLOW_SIMPLE_MUTATIONS=true` turns it off | `test_simple_requests.py`; the Compose check against a real Dagster | built, tried. **Not covered:** the REST posts, and a check of `Origin` / `Sec-Fetch-Site` |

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

1. T6: the longest life of a WebSocket (it is identified once, when it opens).
2. T19: whether the webserver's answer needs a time limit, and the values of the two limits (1 MiB, 30 s are guesses that a normal use does not reach).
3. Where `exp` is in `x-amzn-oidc-data` on a real ALB (the gate reads the header and the payload and uses the earlier); it needs a real ALB (#5, #55).
