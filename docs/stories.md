# Stories: dagster-access-gate (the first version)

Status: draft, 2026-12-01. Agreed in conversation; the details of each story are to be refined when it is taken.
The design is in `design.md`, the threats in `threat-model.md`. **The tests are written first.**

The first version is `audit-only`: it records, it does not refuse (except for a request with no identity,
which is a 401). Identity from `jwt` and `alb`. See the end for what is left out.

## Order

S0 → S1 → S2 → S3 → S5 → S6 → S7 → S8 → S9; S4 is taken after S3 (or before it: it is the form that the first
user needs); S10 can be taken at any time after S2. **S11 is low priority**: taken when there is time after S2,
and dropped if it turns out not to be needed. **S12 (refusing by role) is the second motivation of the project**
(the first is the audit log): it needs S1, S2 and S3, which are built, and is taken next.

## S0. Try, by hand, what the design does not yet know

As the author, I want the facts that decide the design, so that no decision rests on a guess.

- [ ] Does the webserver **run a mutation sent by `GET /graphql?query=…`**? (T8)
- [ ] Does the webserver compress a GraphQL response when the request says `Accept-Encoding: identity`, and
      when it says `gzip`? (to confirm "no compression middleware" in practice)
- [ ] A mutation over the WebSocket is **not executed** (re-check; already tried once on 1.13.31)
- [ ] The result of each is written in `design.md` and `threat-model.md`, with the Dagster version.

Notes: against a Dagster webserver with an empty workspace on the loopback; nothing is sent elsewhere.

## S1. Read a request the way Dagster reads it

As the owner of the audit, I want the gate to find the query and the operation name where the server finds
them, so that no action goes by without a record.

- [ ] Dagster's own `graphql_http_endpoint` is run verbatim in the tests, on a class whose
      `execute_graphql_request` records `(query, variables, operation_name)` (the **oracle**).
- [ ] A corpus of requests goes through the oracle and through the gate, and **any difference in what
      is read fails the test**: `POST` json / `application/graphql` / other `Content-Type`s (the substring
      match), the query in the URL with a harmless body, a form body, repeated `query` parameters,
      repeated JSON keys, `GET`, a list, a body that is not JSON.
- [ ] The gate reads with Starlette's `Request` / `QueryParams` / `request.json()`.
- [ ] What cannot be read (a syntax error, nested too deep, no query, a non-GraphQL body) is classified
      `unreadable` with a reason, and is **passed on** (`audit-only`).
- [ ] The corpus is plain data (a file), so that it can be reused.

Depends on: S0 (for `GET`).

## S2. Name the mutations

As the owner of the audit, I want to know which mutations a request holds, even behind an alias or a
fragment, so that the record says what was done.

- [ ] The root fields of every mutation operation are found through fragments, inline fragments and aliases;
      `operationName` selects the operation; with no name, every operation counts; an undefined fragment is
      `unreadable`. The **alias of each root field is kept** (for S7).
- [ ] `mutations.json` gives each mutation a **category** (and a role, not used yet). A mutation that is
      not in it is category `other`.
- [ ] **The table is complete for the installed Dagster**: a test fails when the installed Dagster has a
      mutation that the table does not know.
- [ ] `graphql-core` is pinned to the range that Dagster needs; a CI job that installs the newest Dagster
      fails on a conflict.
- [ ] The result of parsing is cached by the text of the query; the cache has a limit.

Depends on: S1.

## S3. Know who it is: `jwt`

As the owner of the audit, I want the identity in the record to come from a token that was verified, so
that nobody can be put in the record by a forged header.

- [x] The signature is verified with the public keys of a **JWKS URL or of a file** (JWKS or PEM).
- [x] Accepted `alg` from a list; `none` and HS* are refused. `iss` and `aud` are checked against **lists**;
      `exp` is checked with a small leeway.
- [x] The names of the claims are settings: the subject, the email, the groups or roles.
- [x] Keys are cached by `kid`; an unknown `kid` does not make the gate fetch keys on every request (a rate
      limit, and a negative cache).
- [x] **No identity is a 401**, always. Only `GET /health` is answered without one. The refusal is recorded
      (without a name).
- [ ] A token per fault (wrong key, expired, wrong `iss`, wrong `aud`, `alg: none`, a changed payload) is a
      test (done, in `tests/test_identity.py`). A small **mock IdP** (signs tokens, serves a JWKS) is part of the tests and of `examples/`.

Decide first: D3.

## S4. Know who it is: `alb`

As an operator on AWS, I want the identity that an ALB sends (`x-amzn-oidc-data`) to be verified, so that I can
use `authenticate-oidc` or `authenticate-cognito` as the login.

- [ ] The JWT is verified (ES256); the `signer` of its header must be the configured ARN of the load
      balancer; `exp` is checked; the encoding with padding is handled.
- [ ] The `kid` must have the shape of a UUID **before** it is used to build the URL of the public key
      (`https://public-keys.auth.elb.<region>.amazonaws.com/<kid>`); the host is fixed to the region's
      endpoint; no redirect is followed. Hostile `kid`s (`../`, `@`, long, empty) are tests.
- [ ] The unsigned legacy headers (`x-amzn-oidc-accesstoken`, `x-amzn-oidc-identity`) are not used.
- [ ] The record has the `sub` and the email of the verified claims.

Depends on: S3 (the same checks and the same cache). Decide first: D4.

## S5. Sit in front of Dagster, and the UI works

As a user of Dagster, I want the UI to work as it did, so that the gate is not noticed.

- [ ] HTTP is passed on to the webserver on the loopback, with the body unchanged; the response is passed
      back; `Accept-Encoding: identity` is sent upstream.
- [ ] The **WebSocket** (`graphql-ws` subscriptions) is passed on; the identity is checked when the
      connection is opened.
- [ ] `GET /health` of the gate answers 200 without authentication.
- [ ] Limits: the size of a body, the depth of a query, the size of the cache; timeouts. A request over a
      limit is refused with a clear error and recorded.
- [ ] The gate **refuses to start** with an unsafe configuration (no `aud`, no keys, no upstream).
- [ ] With a real `dagster-webserver` behind it, the UI pages that matter load, and a log stream (a
      subscription) works.

Depends on: S1, S3. Decide first: D5, D6, D7.

## S6. Record who did what

As the owner of the audit, I want a line for each action, so that I can say who did what and when.

- [x] A JSON line is written to **stdout** for each mutation, each of the REST posts
      (`/report_asset_materialization|check|observation/{asset_key}`), each 401 and each `unreadable`.
- [x] **One line per mutation**, flat JSON, with the fields of `design.md` ("What a line says", schema version 1,
      decided 2026-12-03). What it acted on is `targets`, an array of `kind:name` strings (a run, a job, a
      schedule, a sensor, an asset ...).
- [x] `mutations.json` says where each kind of target is (an argument and a key); the gate reads those keys,
      inline or from `variables`, and nothing else. A test fails when a listed argument is not in the
      installed Dagster's schema.
- [x] A launch also records its **run config** (cut to a limit; a setting turns it off).
- [x] **Nothing is lost to a cut:** a cut field is named in `truncated`, and its whole value is written as
      `overflow` lines in chunks, which a reader can join and check by hash (`design.md`, "Nothing is lost to a
      cut"). A value over 1 MiB leaves its length and hash only.
- [x] **`variables` and bodies are never written as they are**: only the listed targets, `detail` and the
      run config of a launch.
- [x] Every line is built with a JSON serializer. A user's text with a newline, a quote or a fake field
      **cannot** forge a line or a field (hostile strings are tests); long values are cut.
- [x] Reads (the UI's polling) are not recorded.

Depends on: S2, S5. Decide first: D8.

## S7. Say who started this run

As the owner of the audit, I want the line of a launch to carry the id of the run it made, so that a run can be
tied to a person.

- [x] The response of a mutation (and of the REST posts) is read, up to **1 MB** (a larger one is recorded as
      `response_too_large`), and passed on unchanged.
- [x] From it: the `__typename` of each result, `runId` / `backfillId`, and whether there are `errors`; the
      message of an error is kept (200 characters in the line, the whole in `overflow` lines). Never the
      whole response.
- [x] A result is found by the **alias** that the query used; two mutations in one request, and a partial
      failure, are tied to the right ids (tests).
- [x] A response that is compressed anyway is recorded as such (`response_compressed`, not decoded).
- [ ] With a real Dagster: **launching a run through the gate puts its run id in the line**, on each
      supported version. (Tried on 1.13.31, 2026-12-03: yes. The other versions come with S10.)

Depends on: S6.

## S8. Run it as an image

As an operator, I want an image to run next to the webserver, so that I do not have to change the Dagster image.

- [x] A Dockerfile (Alpine, about 85 MB, no pip, user 10001, no shell, nothing written); the configuration is environment variables.
- [x] An `examples/compose` with a webserver and the gate (checked in CI by `check.sh`); the webserver listens on the loopback of the
      shared network namespace only, so that it is reachable through the gate only.
- [x] The image is published to GHCR on a tag (2026-12-06, `v0.1.0`): `amd64` and `arm64`, scanned, signed, and the pushed image started. The workflow has a dry run that
      publishes nothing (the first release of dagster-prometheus-exporter was the first run of its workflow, and what it published was wrong).
- [x] (2026-12-06, `examples/helm`) An example of `dagsterWebserver.extraContainers` for the Dagster Helm chart, and of the gate in front of its Service. The chart starts the
      webserver on `0.0.0.0`, so the gate is not the only way in unless a NetworkPolicy closes the others: the example has it, and its check deletes it to see the webserver open.
- [x] CI builds the image and starts it (the gate answers `GET /health`; `scripts/check-image.sh` also checks the user, a JSON refusal and the refusal to start with no identity). The image is what is shipped, so
      this is also what checks `pyproject.toml`, the build backend and the `dagster-access-gate` command.
- [ ] The README says: the gate is in the path (down means the UI is down), the deployment must keep the
      webserver reachable through the gate only, and what is not seen (daemon, CLI, exec).

Depends on: S5. Decide first: D9, D10.

## S9. Find who started a run, afterwards

As the owner of the audit, I want to ask "who started this run?" and get an answer.

- [ ] In `examples/compose` the lines are written to a file; a query with **DuckDB** over that file answers
      "who started run X". CI runs it.
- [ ] The README has the query, and the recommended operations: an INSERT-only user for the collector, TLS, a
      second copy with object lock, retention and who can read.

Depends on: S7, S8. Decide first: D11.

## S10. Notice when Dagster changes

As the maintainer, I want to hear about a change in Dagster before a user does.

- [x] (2026-12-05, `dagster-watch.yml`, every Monday) A scheduled CI job, on the newest and on the oldest supported Dagster: the table is complete, the
      **hash of `graphql_http_endpoint`** is the one that is recorded for that version, and the oracle
      corpus agrees.
- [x] A change in the hash fails the job until someone has looked at it and recorded the new one
      (`tests/dagster_endpoint_hashes.json`). The oldest supported Dagster is the bound of `pyproject.toml`, not the
      version of `uv.lock`. The run-time check of D12 is not part of this and is still open.

Depends on: S1, S2. Decide first: D12.

## S11. Refuse a mutation that is not a JSON `POST` (low priority; drop it if it is not needed)

As an operator, I want a mutation that a browser can send with no preflight to be refused, so that a link, an
image or a form on another site cannot run a mutation through the gate.

Why: S0 (Dagster 1.13.31) showed that the server runs a mutation sent by `GET`, and one sent by a `POST` that
is not JSON (T7, T8). The first version only records these (S1, S6). This story makes the gate refuse them.

- [ ] A request that holds a mutation and is a `GET`, or a `POST` whose `Content-Type` needs no preflight in a
      browser (`text/plain`, `application/x-www-form-urlencoded`, `multipart/form-data`, or none), is refused
      with a clear error and **recorded** (the refusal is a line). **unverified:** the list is from the
      rules of CORS for a request with no preflight; check it against the Fetch standard before it is built.
      The status code (405 or 415) is to be chosen when the story is taken.
- [ ] `application/json` and `application/graphql` pass (a browser needs a preflight for them), and so does
      a read-only query sent by `GET` (S5 is unchanged).
- [ ] It is a setting. The default is to refuse; to be confirmed when the story is taken.
- [ ] A test for each refused shape and each shape that passes. The corpus of S1 is reused.

Depends on: S1, S2 (to know that a request holds a mutation).

## S12. Refuse by role (`enforce`)

As an operator, I want a mutation to be refused when the role of the user is not enough, so that a person who
should only look cannot launch, stop or delete.

**The rules** (decided 2026-12-04; the first ones are the defaults that a reader would ask for):

- A user has **a role or none**: VIEWER < LAUNCHER < EDITOR < ADMIN. It comes from the configuration: a map
  from group (the claim `GROUPS_CLAIM` already reads) to role, optional entries for single users (by `sub` or
  by email), and an optional default role for everybody who is identified. The highest role that applies wins.
  **A user with no role is refused for everything** but `GET /health` (default deny).
- **Reading needs VIEWER**: the pages of the UI, a read-only query, a subscription, a download.
- **A mutation needs the role of the table** (`mutations.json`); one that is not in the table needs ADMIN. A REST
  post that reports an asset event needs EDITOR, like `reportRunlessAssetEvents`.
- **A request with several mutations is refused whole** if one of them is not allowed: nothing is passed on.
- **A request that cannot be read is refused for every role** (`unreadable`), except a GraphiQL page view,
  which is a page and needs VIEWER.
- A refusal is a **403** (`Forbidden`, no reason in the answer), nothing is passed on, and the record has a
  `refused` line for each mutation (or for the request, when it is not a mutation) with the `role` of the user and
  the `required_role`. The lines of the mutations that are allowed carry the `role` too.
- A WebSocket needs VIEWER when it is opened.
- **`audit-only` rehearses** (decided 2026-12-04): it passes everything, and puts the `role`, the `required_role` and `allowed`
  on the lines, so that an operator sees who `enforce` would refuse before turning it on. With no role configured they
  are `null`. A refused line has no `outcome`: it did not run.

**Tasks**

- [x] `D13` is decided first (2026-12-04, Dagster+ is the authority): the roles of `deleteRun` and of the backfill mutations, checked against the
      documentation of Dagster+. The answer is written in `design.md` and in `mutations.json`.
- [x] Settings: `DAGSTER_ACCESS_GATE_MODE` (`audit-only`, the default, or `enforce`), `..._ROLES_GROUPS`
      (`group=ROLE,...`), `..._ROLES_USERS` (`user=ROLE,...`), `..._DEFAULT_ROLE`. In `enforce` the gate
      **refuses to start** if nobody can get a role (no group, no user, no default), if a role is not one of the
      four, or if a group map is set and `GROUPS_CLAIM` is not.
- [x] **The bypass tests come first.** The corpus of S1 goes through the gate with a role one step below the one
      that its mutation needs: whatever Dagster's own endpoint would execute as a mutation, the upstream is
      **never called**. And for every mutation of the installed Dagster, a role below the table is refused and
      the role of the table is passed on.
- [x] The cases above each have a test: no role, each of the four roles on reading, an unknown mutation, a REST
      post, several mutations in a request (one denied), an unreadable request, a GraphiQL view, a WebSocket.
- [x] With a real Dagster (1.13.31, mock issuer, 2026-12-04): a VIEWER cannot launch, a LAUNCHER can, a LAUNCHER cannot reload a code location, an
      ADMIN can.
- [x] The record: `role`, `required_role` and `allowed` on the lines, `refused` as an event type; the design is updated.
- [x] The README says how to turn it on and what each role may do (a table from `mutations.json`).

Depends on: S1, S2, S3. Decide first: D13.

## Decisions to take

The items that `design.md` and `threat-model.md` leave **open**, and what S0 added. Each is a question to
answer **before** the story named with it (the story says "Decide first"). The answer is written back in
`design.md` and `threat-model.md`, and the box is ticked.

**Before S1**

- [x] **D1. Refuse a mutation that is not a JSON `POST`?** S0 (Dagster 1.13.31): the server runs a mutation
      sent by `GET`, and one sent by a `POST` that is not JSON (T7, T8). A browser can send both with no
      preflight (a link, an image, a form). **Decided 2026-12-02:** make it a story, S11, with a low
      priority, and drop S11 if it turns out not to be needed. S1 and S5 are unchanged: the first version
      records these requests and passes them on.
- [ ] **D2. Tell Dagster about it?** The same finding. No issue or PR about it was found, and
      `dagster-io/dagster` shows no `SECURITY.md`. If yes, privately and not as a public issue. This is not
      a story of the gate; it is here so that it is decided.

**Before S3 and S4**

- [ ] **D3. Check the identity facts that were only believed** (`design.md`, "Identity"): the lists of
      accepted `iss` and `aud` for Entra ID v1.0 and v2.0 tokens, and `sub` against `oid` in Entra ID. Read
      the IdP's documentation, and mark what stays **unverified**.
- [ ] **D4. Machine clients behind an ALB with `authenticate-oidc`.** A client with no session is sent to
      the IdP. A listener rule that forwards a request with an `Authorization` header skips the login, so
      the gate has to verify that JWT for certain. Decide the supported way, or say that it is not
      supported in the first version.

**Before S5**

- [ ] **D5. The longest life of a WebSocket** (T6). The authentication of an ALB expires, and the load
      balancer has an idle timeout. Decide the limit, and that the gate closes the connection at it.
- [ ] **D6. The limits** (T19): the size of a body, the depth of a query, the size of the cache, the
      timeouts. The values.
- [ ] **D7. The configurations that the gate refuses to start with** (T20): the list (no `aud`, a wrong
      ARN, no keys, no upstream ...).

**Before S6**

- [ ] **D8. Audit the downloads?** (`GET /download_debug/{run_id}`, `/logs/{path}`, the notebooks.) A debug
      file holds the event log of a run, which can be sensitive. Options: never; an option that records a
      `download` event.

**Before S8 and S9**

- [ ] **D9. ECS or EKS first?** The examples differ, and so does the way to keep the webserver reachable
      through the gate only.
- [x] **D10. The license.** **Decided 2026-12-02: MIT**, as in dagster-prometheus-exporter and dagster-otel.
      (The authors of dagster-authkit used Apache-2.0.)
- [ ] **D11. How much loss is acceptable between stdout and the store?** stdout is lost when the collector
      is down; a file that is tailed is safer. Decide what the README recommends.

**Before S10**

- [ ] **D12. At start, read `/server_info` and the schema, and warn about a mutation that is not in the
      table and about a Dagster newer than the ones tested?** S10 does the same in CI; this is the same
      check at run time.

**Later (not in the first version; see L1 to L3)**

- [x] **D13. The role of `deleteRun` and of the backfill mutations.** **Decided 2026-12-04: Dagster+ is the authority.**
      `deleteRun` is LAUNCHER (the page of Dagster+), a reload and a shutdown of a code location are EDITOR (the page, and
      the permission that Dagster asks for), `launchMultipleRuns` is LAUNCHER (it launches runs), and cancelling a backfill is
      LAUNCHER (the changelog of Dagster 1.8.9). Launching, resuming and re-executing a backfill, the dry runs, the sensor
      cursor, reporting asset events, auto-materialize and concurrency are EDITOR because Dagster+ says nothing (**not
      verified**). The sources and the reasons are in `design.md` ("Categories, and roles").
- [ ] **D14. `trusted-headers` as an opt-in source**, if people who use Authelia ask. It would refuse to
      start unless the gate can be shown to be reachable through the proxy only.
- [ ] **D15. The external role resolver** (the gate sends the identity to a URL and gets a role).
- [ ] **D16. Fluent Bit to ClickHouse** (the HTTP interface, `JSONEachRow`) is not tried (L1). The Fluent
      Bit half was tried on 2026-12-01 with another source of JSON lines on stdout (Fluent Bit 5.2.1:
      `tail`, then `grep` on lines that start with `{"event_type"`, then `parser json`, then the `s3`
      output), and it worked.

## Left out of the first version

- **L1.** The demo with Fluent Bit and ClickHouse (a second compose profile; the way from Fluent Bit to
  ClickHouse is not yet tried).
- **L2.** The external role resolver (the gate sends the identity to a URL and gets a role). Refusing by role is S12.
- **L3.** Auditing the downloads, adding the user as a tag of the run, a Helm chart of its own, the written
  settings for each IdP (ALB, IAP, Entra ID, Cloudflare Access, Cognito).
- Not goals: authentication of its own, actions outside the webserver, proving that a record was not changed.

## Rules for every story

- The tests come first, and the bypasses come first among the tests.
- `ruff`, `mypy` (strict) and the tests pass; nothing is run against anything that is not on the machine.
- The behaviour that was **unverified** in the design is tried before something depends on it, and the result
  is written back in `design.md`.
- A decision named in "Decide first" is taken before the story, and written back in `design.md` and
  `threat-model.md`.
