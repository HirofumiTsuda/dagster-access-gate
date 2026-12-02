# Threat model: dagster-access-gate

Status: second draft, 2026-12-01, cut down to **what the gate itself can stop**. Written from `design.md`;
nothing is implemented. **open** = not decided. **unverified** = believed, not tried.

## What is protected

1. The **record** of who ran what is correct and has no hole in it (the first purpose).
2. In `enforce`: a user cannot run a mutation that their role does not allow.
3. The record does not hold what it must not (a secret from the config of a run).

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
| T1 | A forged or altered identity token | another person's name in the record | signature check; `alg` from an allow list (`none` and HS* refused); `iss`, `aud`, `exp` (small leeway) | unit, one token per fault | design |
| T2 | `alb`: a token of another load balancer or environment | the same | `signer` must be the configured ARN | unit | design |
| T3 | `alb`: the `kid` of the header builds the URL of the public key | a crafted `kid` can steer the request | `kid` must match the UUID shape; the host is fixed to the region's endpoint; no redirect | unit: `../`, `@`, long, empty | open |
| T4 | Unknown `kid` on every request | load on the key endpoint | cache by `kid`, rate-limited refresh, negative cache | unit | design |
| T5 | No identity | an action that cannot be attributed | 401, always (no option); only `/health` is open; the refusal is recorded | unit | design (decided) |
| T6 | A token or a WebSocket outlives its time | actions after the end of a session | `exp` checked on every HTTP request; a longest life for a WebSocket | integration | open |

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
| T15 | **Log injection:** a user's text holds a newline, a quote, a fake field | a **forged line** | every line is built with a JSON serializer, never by concatenation; long values are cut | unit: hostile strings | design |
| T16 | The response is not read (compression, streaming, too large) | no run id in the line | `Accept-Encoding: identity` upstream; limit 1 MB; recorded as `response_too_large` / `unreadable`; time and request id still allow a join by hand | unit, integration | design (decided) |
| T17 | The run id is taken from the wrong place (alias, two mutations, a partial failure) | a person is tied to the wrong run | results are looked up by the alias the query used | unit | design |
| T18 | A secret in the record (`variables`, config, an error message) | the secret is kept as long as the log | `variables` and bodies never logged; an error message cut to 200 characters (a setting) | unit | design (decided) |

### The gate itself

| # | Path | Effect | What stops it | Test | Status |
|---|---|---|---|---|---|
| T19 | A huge body, a deeply nested query, many different queries, a slow client | slow or out of memory | limits on the size, the depth, the cache; timeouts | unit, load | open (the values) |
| T20 | An unsafe configuration (no `aud`, a wrong ARN) | the threats above come back | the gate refuses to start with an unsafe combination | unit | open |

## Not the gate's job (the README says it, nothing more)

- **Reaching Dagster without the gate** (another pod, a security group that is too open): the webserver
  listens on the loopback only and the target accepts the load balancer only. The gate cannot check it.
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
