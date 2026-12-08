# Design: dagster-access-gate

Status: 2026-12-07. The audit path, `enforce`, the image and the examples are built and were tried against a real
`dagster-webserver` 1.13.31. The `alb` source was tried once on a real ALB with Cognito (2026-12-08, `examples/aws-ecs`), with roles by email; groups and other providers are not tried.
Where a section says "built", it was tried; the rest is the design that the stories follow.
Items marked **open** are not decided. Items marked **unverified** are what is believed but was not tried.

## What it is

A sidecar in front of the Dagster OSS webserver (`dagster-webserver`). The first purpose is to be able to
say **who ran what**: who launched which run, who stopped it, who turned a schedule on, who reloaded the
workspace, with what result, as JSON lines.

1. **Audit (the first purpose).** Every action that goes through the webserver is recorded with the verified
   identity of the user, what it was, what it acted on, and how it ended (including the id of the run that
   a launch made).
2. **Access control (optional, later).** In the mode `enforce`, a request is refused when the role of the
   user is not enough for a mutation in it (RBAC by mutation). The mode is `audit-only` by default: the gate
   records and does not refuse. The name of the project keeps room for this.

It is delivered as a **Docker image**. Python is how it is written, not what is shipped.

### Not goals

- **Authentication is not owned.** No users, no passwords, no sessions, no login page, no LDAP. Who the
  user is comes from outside (see "Identity"). The only authentication code is the **verification of a
  JWT** that someone else issued.
- Actions that do not go through the webserver. The gate cannot see what the daemon starts (schedules and
  sensors), the `dagster` CLI, or `kubectl exec`. Runs started by the daemon carry the tags of Dagster
  itself (`dagster/schedule_name` …), which say *what* started them, not *who*.
- Scoping by code location or by asset (Dagster+ does that).
- Changing the Dagster UI (no injection of a user menu: it is brittle, and the CSP gets in the way).
- Holding any state. The gate has a configuration and a table, and nothing that has to be backed up.

## What counts as an action

What the webserver accepts, read in `dagster_webserver/webserver.py` (main, 2026-12-01):

| Route | What | Audited |
|---|---|---|
| `POST /graphql` | any mutation | yes, by the name of each mutation |
| `GET /graphql` | the query string is executed; **a mutation sent so is run** (tried 2026-12-07 on 1.13.31) | yes, the same way |
| `POST /report_asset_materialization/{asset_key}`, `/report_asset_check/{asset_key}`, `/report_asset_observation/{asset_key}` | an asset event reported from outside | yes: path, asset key, outcome |
| `GET /download_debug/{run_id}`, `/logs/{path}`, `/notebook`, `/dagit/notebook` | downloads (a debug file holds the event log of a run, which can be sensitive) | **open:** an option, `download` events |
| `WebSocket /graphql` | subscriptions (read only; see below) | the connection, not the frames |
| `/server_info`, `/dagit_info`, static files, the UI | information, assets | no |

## Where it runs

```
browser ─▶ [proxy / ALB: login] ─▶ [gate :8080] ─▶ [dagster-webserver 127.0.0.1:3000]
                                       │
                                       └─ JSON lines on stdout ─▶ Fluent Bit ─▶ ClickHouse
```

- The webserver listens on the loopback only; the gate is the only way to it (same pod / same ECS task).
  If the webserver can be reached directly, the gate is bypassed and the audit has holes. This is a
  requirement of the deployment, not something the gate can check. **open:** how to document it for ECS and
  for EKS.
- **One gate per webserver Pod.** The Dagster Helm chart has a place for it: `dagsterWebserver.extraContainers`
  (and `extraPrependedInitContainers` for native sidecars on Kubernetes 1.29 and later; read in
  `helm/dagster/values.yaml`, 2026-12-01). With several replicas there are several gates; they hold no
  state, so nothing is shared (each one caches the public keys on its own). A gate that is a separate
  Deployment in front of the Service is possible, but the webserver is then reachable by the Pod address,
  and a NetworkPolicy has to be what keeps the gate in the way: this is why the sidecar is the form.
- The gate is in the path: when it is down, the UI is down. Said in the README.
- `GET /health` of the gate answers without authentication (a load balancer's health check carries none).

## Identity

The gate asks one question of a request: **who is this?** The answer is an `Identity` (the subject, an
email, groups or roles), or nothing. The ways to answer are **sources**, tried in the order configured.

**Only a signed identity is accepted**: a token that someone else issued and that the gate verifies. No
source believes a plain header (a `trusted-headers` source was left out: its safety rests on the network
isolation of the gate, which the gate cannot check, and a mistake there is a forged name in the record).

| Source | What it verifies | For |
|---|---|---|
| `jwt` | a JWT in a header, with a public key from a JWKS URL or from a file, and the issuers and audiences that are configured | Google IAP, Cloudflare Access, tokens of Cognito/Keycloak/Okta/Entra ID, `Authorization: Bearer` of a machine client |
| `alb` | `x-amzn-oidc-data`, with the public key of its `kid` and the ARN of the load balancer | AWS ALB with `authenticate-oidc` / `authenticate-cognito` |

What a `jwt` source is told (all in the configuration):

- the header, and whether it has a `Bearer ` prefix;
- the public keys: a JWKS URL, **or a file** (JWKS or PEM; for a network that cannot reach the URL);
- the **lists** of accepted issuers and audiences (Entra ID has v1.0 and v2.0 tokens, whose `iss` and `aud`
  differ; one application can see both. **unverified**, to be checked before it is built);
- the algorithms, and the clock leeway;
- the **names of the claims**: the subject, the email, the groups or the roles. IdPs differ (Entra: `oid`,
  `preferred_username`; Cognito: `cognito:groups`).

Rules, for every source:

- **Nothing verified, no identity.** A header is not believed because it is there.
- **A request with no identity gets a 401, always** (decided 2026-12-01; there is no option to let it
  through): an action that cannot be attributed is what the audit exists to prevent, and a request with no
  identity means that the login in front of the gate is not working. Only `GET /health` is answered
  without one. The refusal is itself recorded (without a name).
- JWT: algorithms from an allow list (ES256, RS256 …); `none` and HS* are refused; `iss`, `aud`, `exp` are
  checked; keys are cached by `kid`, and a `kid` that is unknown does not make the gate fetch keys on
  every request (rate limited).
  - **Built 2026-12-03** (`identity.py`, with PyJWT and `cryptography`; not yet in the path of a request): a
    token is checked in this order. Its `alg` must be in the configured list, which can only hold ES256/384/512,
    RS256/384/512 and PS256/384/512, so a token with `alg: none`, or one signed with HMAC with a public key as
    the secret (the key-confusion attack), is refused before any key is looked at. Its `kid` only picks among
    the keys that the gate holds: it is never a URL, and the `jku`, `x5u` and `jwk` of the header are ignored.
    Then the signature, `exp`, `iss` and `aud` are required and checked (a list of issuers and a list of
    audiences, any of them will do; a verifier with none is refused at the start), `nbf` and `iat` with the
    leeway. The subject must be a non-empty string in the configured claim, else the token is refused.
  - **Keys.** From a file (a JWKS, or one public key in PEM; a private key in the file is refused at the start)
    or from a URL (`https`, or `http` on the loopback; no redirect is followed; at most 1 MiB). A symmetric key
    (`oct`) and a key whose `use` is not `sig` are left out of a key set, and a set with no usable key is
    refused. From a URL, the keys are kept by `kid`; an unknown `kid` is answered from what is known and the URL
    is asked again at most once in 30 seconds (and not at all while a fetch is under way: the requests wait for
    it); the keys are taken again after an hour so that a withdrawn key stops working, and when that fails the
    keys of before keep working. When there are no keys and they cannot be had, the token is refused
    (`keys_unavailable`): the gate does not guess.
  - **Why a token is refused** is one of `no_token`, `malformed`, `algorithm_not_allowed`, `unknown_key`,
    `keys_unavailable`, `bad_signature`, `expired`, `not_yet_valid`, `wrong_issuer`, `wrong_audience`,
    `missing_claim`, `no_subject`. It goes in the refusal line (without a name).
  - Tried with a mock IdP (`tests/mock_idp.py`): ES256 and RS256, a wrong key, a changed payload, an expiry
    with and without leeway, a wrong and a missing issuer and audience, `none`, HMAC with each public key, a
    `kid` that nobody holds, the headers that name a URL, a file of each kind, and the cache of the URL source.
    Not yet tried against a real IdP.
  - **In the path of a request (built 2026-12-03).** Every request but `GET /health` is identified before
    anything of it is read. With no identity the answer is **401** (`WWW-Authenticate: Bearer`), or **503** when
    the keys cannot be had (so that an operator sees a problem of the gate and not a failing login). The answer
    is only `Unauthorized`: the reason is in the record, never in the answer. The refusal is a line of
    `event_type` `unauthenticated` with the reason, the method, the path and the peer, **without a name**, and
    nothing of the request is read or passed on, so a refused mutation does not name the mutation.
  - **The identity is on every line** (`sub` and `email`), the lines of requests that cannot be read included.
  - **The header that carried the token is not passed to the webserver**: it is a credential for the gate. The
    header is looked up without regard to case, an optional `Bearer ` prefix is taken off, and two headers of
    that name are refused (the gate and another reader could pick different ones). A token in the URL or in a
    cookie is not an identity.
  - **A WebSocket** is identified when it is opened; with no identity it is closed (1008) before it reaches the
    webserver, and recorded (`method` `WEBSOCKET`). A WebSocket that lives on is not checked again: the longest
    life is still open (T6).
  - **Settings** (`DAGSTER_ACCESS_GATE_JWT_…`): `HEADER` (`Authorization`), one of `JWKS_URL` and `KEY_FILE`,
    `ISSUERS` and `AUDIENCES` (comma separated, both required), `ALGORITHMS` (`ES256,RS256`), `LEEWAY` (30
    seconds), `SUBJECT_CLAIM` (`sub`), `EMAIL_CLAIM` (`email`), `GROUPS_CLAIM`. **The gate does not start**
    without a way to tell who a request is, with both a URL and a file, with no issuer or no audience, with an
    algorithm that is `none`, HMAC or unknown, with a URL that is not https (the loopback excepted), with a key
    file that is missing, is not a key or holds a private key. `create_app` takes the authenticator as a
    required argument, so that there is no way to build a gate that lets everybody in.
    What else comes from the settings (the mode, the roles, whether the run config is recorded, how much of an answer is
    read) is one value, `Policy` (`policy.py`), which `Settings.policy` builds and `server.py` passes whole; a test fails
    when a field is added to `Policy` that `Settings` does not carry.
  - Tried against a real `dagster-webserver` 1.13.31, with a mock IdP that served the key set by URL: no token,
    a wrong signature and an expired token were 401 and each a line without a name; with a good token a read, a
    page of the UI and a `launchRun` went through, and the line of the launch had `sub` and `email`; stdout had
    only JSON lines, and no token in them. Not against a real IdP.
- `alb`: the `signer` of the JWT header must be the configured ARN (the AWS documentation asks for it);
  the public key is at `https://public-keys.auth.elb.<region>.amazonaws.com/<kid>`; the unsigned legacy
  headers (`x-amzn-oidc-accesstoken`, `x-amzn-oidc-identity`) are not used; the encoding has padding.
  The target's security group should accept the load balancer only.
  **Built** (#5) from the documentation, then **tried on a real ALB with `authenticate-cognito`** (2026-12-08, `ap-southeast-2`, ECS Fargate, `examples/aws-ecs`): the signature and the `signer` were accepted, `sub` and `email` were in the lines, a VIEWER was refused and an EDITOR was let through. Which of the header or the payload carried `exp` was not looked at. AWS Emulator does not do the code exchange or forward `x-amzn-oidc-data`. The `signer` and the shape of the `kid` are checked before the key is fetched;
  keys are cached per `kid` (1 h, kept if a refresh fails), a `kid` that is not known is not asked again for 30 s, and at most 10 fetches a minute are made. `exp` is read from the header **and** the payload (not verified which a real ALB uses;
  the documentation says header): one is required, the earlier counts. Settings: `DAGSTER_ACCESS_GATE_IDENTITY=alb`, `..._ALB_ARN`; the `JWT_*` keys, issuers and audiences are refused with it.
- The log has the verified `sub` **and** the id of the configured claim (for Entra ID, `oid`: its `sub`
  is different for each application, so it cannot be joined with another application's log).
  **unverified:** the behaviour of `sub` and `oid` in Entra ID is from memory.

**Machine clients** (a Prometheus exporter, CI) present a JWT from the IdP (client credentials) with the
`jwt` source; there is no static service token. **open:** on an ALB with `authenticate-oidc`, a client
without a session is redirected to the IdP, so a listener rule that forwards a request with an
`Authorization` header without the authentication action is needed, and the gate then has to verify the
JWT for certain. **unverified.**

**Groups** matter only for enforcement. Where `groups` comes from depends on the IdP. Cognito's UserInfo
endpoint does not return `cognito:groups` (community reports, **unverified** against the current
documentation); the ID token and the access token have it. With the `alb` source, the claims are those of
UserInfo, so a Cognito pool needs the groups copied to a custom attribute (a Post Authentication Lambda),
or the `jwt` source on a token that has them. Google IAP's signed header has no groups (it has the email,
the subject, the domain and the access levels), so on GCP a role comes from the email. Entra ID puts at most
200 groups in a JWT; past that it puts a marker (`_claim_names` / `_claim_sources`, or `hasgroups`) in place
of the groups, and the groups have to be read from Microsoft Graph: **a marker is "unknown", not "none"**,
and app roles are the better source for roles (**unverified** that they have no such limit).

### Settings for the usual places (in the README, not in the code)

| Where | Source | Notes |
|---|---|---|
| AWS ALB | `alb` | the ARN of the load balancer; the target accepts the ALB only |
| Google IAP | `jwt` | header `x-goog-iap-jwt-assertion`; keys `https://www.gstatic.com/iap/verify/public_key-jwk`; issuer `https://cloud.google.com/iap`; the audience depends on the backend (GKE/GCE, Cloud Run, App Engine). Read from Google's documentation |
| Azure App Service / Container Apps (built-in authentication) | `jwt` | the header `X-MS-TOKEN-AAD-ID-TOKEN`, with the **token store** on; the unsigned `X-MS-CLIENT-PRINCIPAL*` headers are not used |
| Azure on AKS | `jwt` | oauth2-proxy with the Entra ID provider in front (Application Gateway has no OIDC login: **unverified**) |
| Cloudflare Access | `jwt` | header `Cf-Access-Jwt-Assertion` (**unverified**) |
| Cognito | `jwt` | the **ID** token: the access token has `client_id` and no `aud`, so the gate refuses it (tested with moto and AWS Emulator, #53); groups in `cognito:groups`, algorithm RS256 |
| Keycloak, Okta | `jwt` | the ID or access token; the claim for the groups differs |
| oauth2-proxy | `jwt` | it can pass the ID token in `Authorization` (**unverified**) |
| a proxy that sends plain headers only (Authelia's forward-auth) | — | put oauth2-proxy, Pomerium or authentik, which can pass a JWT, in front; or see the open question about an opt-in `trusted-headers` |
| a laptop, a test | `jwt` | `examples/` has a **mock IdP** (signs tokens, serves a JWKS); the tests need one anyway |

## Reading a request

- The query is parsed with **graphql-core, pinned to the range that Dagster needs (`>=3.2,<3.3`)**, so
  that the gate and the server read a query alike. A difference between two parsers is how a record has a
  hole in it, and, in `enforce`, how a gate is bypassed.
- The roots of a mutation are collected through fragments and inline fragments; an alias does not hide
  one; `operationName` selects the operation; with no name, every operation counts. **The alias of each
  root field is kept**, because the response is keyed by it (see "Audit log").
- **Where the server reads the query is what the gate must mirror** (read in `graphql_http_endpoint` of
  `dagster-io/dagster`, main, 2026-12-01; to be checked against each supported version):
  `GET` reads the **query string**; `POST` whose `Content-Type` *contains* `application/json` reads the
  JSON body; one that *contains* `application/graphql` takes the raw body as the query; **any other
  `POST` reads the query string, not the body**. A gate that looks only at a JSON body misses
  `POST /graphql?query=mutation{…}` with `Content-Type: text/plain`. So the gate applies the same
  decision, with the same substring match, and reads with the classes that the server uses (Starlette's
  `Request`, `QueryParams`, `request.json()`): which of several `query` parameters wins, and duplicate
  keys in JSON, then agree by construction. **A mutation sent by `GET` is run** (tried 2026-12-07 on 1.13.31, and the source has no check), so the gate treats it as any other.
- The server does not accept a batch (a list is an error: it calls `.get` on it).
- What cannot be read (a syntax error, a spread of an undefined fragment, an `operationName` that is not in
  the document, a body that is not a GraphQL request, a query nested too deep): in `audit-only` it is
  **passed on and recorded as `unreadable`** with the reason (the server will answer an error); in
  `enforce` it is refused, for every role.
- **"Nested too deep" is not a depth that the gate chooses.** graphql-core stops a document at about 200
  levels of selection (199 parsed, 200 refused; graphql-core 3.2.14), and the limit comes from the
  recursion limit of Python, so it depends on how deep the call already is where the parse is made. The
  gate and the Dagster webserver can therefore differ by a few levels. The safe direction is the one that
  can happen: a query that Dagster parses and the gate does not is **recorded as `unreadable` (`too_deep`)
  and passed on**, so the record has a line. The reverse (the gate parses, the server refuses) does no
  harm. A fragment chain too long to follow is `too_deep` too. Tried on 2026-12-02.
- A root field that is skipped by `@skip` or `@include` still counts, and with no `operationName` every
  operation of the document counts: the record may say too much, never too little.
- The result of parsing is cached by the text of the query (the UI repeats the same ones). Measured, on
  this machine: parsing a 1.5 KB query 1.9 ms, a 3.5 KB one 8.7 ms, a cached lookup 0.09 µs. Limits on
  the size of a body and on the cache are needed (parsing is a way to make the gate work, in any language).
- **WebSocket:** the webserver speaks the legacy `graphql-ws` subprotocol only. A mutation sent over it
  is **not executed** on Dagster 1.13.31 (`The subscription field '…' is not defined`; tried against an
  empty workspace). This rests on graphql-core's behaviour, so an integration test has to watch it.
  Tried again on 2026-12-07, with a client: `terminateRun` over `graphql-ws` got an `error` frame with that message, and nothing ran.
  The identity is checked when the connection is opened. **open:** the longest life of a connection
  (the authentication of an ALB expires), and the idle timeout of the load balancer.
- In the WebSocket protocol the name of the operation is `operation_name`, not `operationName` as over
  HTTP: another difference to keep in mind if the frames are ever inspected.

## Audit log

JSON lines on **stdout**; the transport and the store are not the gate's business. A collector (Fluent
Bit, FireLens on ECS …) sends the lines to the store that the deployer chooses: CloudWatch Logs, S3 with
Athena, Cloud Logging, Loki, OpenSearch, ClickHouse … The **demo** uses ClickHouse (its HTTP interface,
`JSONEachRow`; **unverified**, to be tried when the demo is made). ClickHouse is light for a demo and
heavier than a managed store to run (disk, backups, upgrades, `TTL`, grants), though the volume of an
audit log is small enough for one node; the README does not push it.

### What is recorded, and where it goes

Written 2026-12-03, from the first version that writes lines (tried against a real `dagster-webserver`
1.13.31).

- **Recorded:** each mutation of a request (one line each), each REST post that reports an asset event, each
  request that cannot be read (every reason, so that a request that the gate cannot read but the server
  might run still leaves a line), and a request refused because its target is not ASCII.
- **Not recorded:** a read-only query, a page of the UI, a GraphiQL page view (a `GET` that accepts
  `text/html`), and the WebSocket (a mutation over it is not executed).
- **The line is written after the answer is known**, so it says how the request ended, and it is written when
  the upstream is down too (the status is then 502). Until the answer is read (S7) `outcome` is `unknown`.
- **A failure while reading a request does not stop it.** In `audit-only` the request is passed on, and the line
  is an `unreadable` one with the reason `internal_error`; the error is logged on stderr.
- **A path is recognised by its end** (`/graphql`, `/report_asset_<kind>/...`), because the webserver can be
  served under a path prefix (`--path-prefix`) and the gate does not know it. A path that only looks like one
  costs a line of noise; one that is missed would cost a hole.
- **stdout holds the audit lines and nothing else.** uvicorn writes its access log to stdout, not as JSON and
  with the whole URL (so a mutation sent by `GET` would be copied into it): it is turned off. uvicorn's other
  logs go to stderr.

### What a line says

**Decided 2026-12-03.** One line is one JSON object on one line of stdout. It is **flat** (no nested
objects, so that DuckDB, ClickHouse `JSONEachRow` and Fluent Bit read it as it is), and **one line per
mutation**: a request with two mutations writes two lines, each with its own run id and outcome, tied by the
same `request_id`. A request that holds no mutation writes no line (reads are not recorded).

| Field | Meaning |
| --- | --- |
| `schema_version` | `1`. Raised when a field is removed or changes its meaning; a new field does not raise it. |
| `event_type` | `mutation`, `rest_post`, `unauthenticated`, `unreadable` or `overflow` (`refused` in `enforce`, later). |
| `time` | UTC, ISO 8601, milliseconds, `Z`: `2026-12-03T10:15:30.123Z`. |
| `request_id` | Made by the gate (a random id), one per request; shared by the lines of one request. |
| `mode` | `audit-only` (or `enforce`). |
| `sub`, `email` | From the verified token, else `null`. |
| `peer_ip`, `forwarded_for` | The address of the connection, and the `X-Forwarded-For` header as it came (cut). **Neither is trusted**: behind a load balancer the peer is the balancer, and only the last entry of the header was added by it. The reader interprets them. |
| `method`, `path` | Of the request. The path of a REST post holds the asset key. |
| `http_status` | The status of the answer, but success is read from the body (GraphQL answers 200 on a failure). |
| `index` | Position of the mutation in the request (`0`, `1` ...). Only on `mutation` lines. |
| `operation` | The name of the mutation (`terminateRun`), or the route of a REST post. |
| `alias` | The alias that the query gave it, else `null`. |
| `operation_name` | The GraphQL `operationName` of the request, else `null`. |
| `category` | From `mutations.json` (`launch`, `terminate`, `delete`, `backfill`, `schedule`, `sensor`, `asset`, `partition`, `concurrency`, `workspace`, `component`, `ui`, `other`). |
| `outcome` | `success`, `error` or `unknown` (the answer could not be read: too large, compressed, not JSON). |
| `result_type` | The `__typename` of this mutation's result (`TerminateRunSuccess`, `RunNotFoundError`, `PythonError` ...). |
| `targets` | **What it acted on**: an array of strings, each `kind:name`. See below. |
| `detail` | A short change that is not a target: `paused=true` for `setAutoMaterializePaused`, `limit=5` for `setConcurrencyLimit`, else `null`. |
| `run_config` | For a launch only: the run config that was sent, as a string, cut to a limit. See below. |
| `truncated` | The names of the fields that the line had to cut (`[]` when none). The rest is in `overflow` lines. |
| `error_message` | The message of the error, the first 200 characters (the whole message is in `overflow` lines), else `null`. |
| `reason` | On `unreadable` and `unauthenticated` lines: why (`syntax_error`, `no_token`, ...). |

- **`targets`** (decided 2026-12-03) lists what the mutation acted on, so that one query answers "what
  happened to run X". The kinds: `run:<id>`, `backfill:<id>`, `job:<location>/<repository>/<job>`,
  `schedule:<location>/<repository>/<name>`, `sensor:<location>/<repository>/<name>`,
  `asset:<path joined by />`, `partition:<definition>/<key>`, `location:<name>`, `concurrency:<key>`,
  `component:<location>/<id>`, `partition_set:<location>/<repository>/<name>`, and, for the two stops that
  take ids only, `schedule_id:<id>` and `sensor_id:<id>`. The ids that a result holds (the run a launch made, the backfill) are added as `run:` and
  `backfill:`, and the category tells "started" from "stopped". A mutation can have several targets
  (`terminateRuns`, `wipeAssets`); the array and each string are cut to a limit (see "Nothing is lost to a cut").
- **Who turned a schedule or a sensor on or off is recorded.** Tried against the schema of Dagster 1.13.31:
  the mutations that turn them on take a selector with names (`schedule:...`); the two that turn them off
  take **ids only**, so a stop line has `schedule_id:<id>` or `sensor_id:<id>`, and the name only if the
  response has it (the client chooses what to ask for, so it is not guaranteed).
- **Where the targets are read:** `mutations.json` says, for each mutation, which argument and which key
  hold each kind of target (`scheduleSelector.scheduleName` ...). An argument can be written inline in the
  query or given in `variables` (or taken from the default of a variable); the gate reads **only the listed
  keys** from any of them, and converts only the arguments that a target reads. A test fails when a listed
  argument does not exist in the installed Dagster's schema, or when the installed Dagster has a mutation that
  acts on something and has no target. Built 2026-12-03; tried against a real webserver: no secret from a run
  config or from `variables` reached a line.
  - A target is `kind:part/part`; each part is a list of **alternative** paths (the first that has a value
    wins: `jobName`, else the older `pipelineName`), and a target with a part that has none is dropped.
  - A path ending in `[]` is a list of strings to join with `/` (an asset key). Any other path must be a
    string: a number, a list or `true` is no value.
  - `each` names a list and makes one target per element (`runIds`, the selectors of `launchMultipleRuns`);
    `.` is the element and a leading `$` is the arguments again (`deleteDynamicPartitions` reads its
    definition from the arguments and each key from the list).
  - **GraphQL reads a single value where a list is expected as a list of one**, in the query and in the
    variables (`runIds: "a"` is `["a"]`), so the gate does too: leaving it out would record less than was
    done.
  - At most 10 000 targets are read from one mutation, and a list is not walked past that.
- **The run config is recorded for a launch** (`launchRun`, `launchPipelineExecution`,
  `launchMultipleRuns` and the re-executions), so that "with what config" survives `deleteRun`: Dagster
  keeps the run config in its own database (`run_body` of the `runs` table, read in the sources of 1.13.31)
  and shows it in the UI, so the record does not make a secret more public than Dagster already does. Not
  putting a password in a run config is a matter of operation (Dagster advises `EnvVar`), and the README says
  so in one line. The config is cut in the line to a limit (8 KB, `DAGSTER_ACCESS_GATE_MAX_RUN_CONFIG`) and the
  whole of it is kept in `overflow` lines, and it can be turned off (`DAGSTER_ACCESS_GATE_RECORD_RUN_CONFIG`,
  on by default).
  - Built 2026-12-03 for `launchRun`, `launchPipelineExecution`, the two re-executions,
    `launchMultipleRuns` and `launchPartitionBackfill`. A string is kept as it was sent (YAML or JSON text);
    an object is written as JSON, keys in the order that was sent. For `launchMultipleRuns` it is a JSON array,
    one entry for each run and `null` for one with no config, so that it lines up with the jobs in `targets`.
  - Tried against a real webserver with a 20 KB config: the line held the first 8192 characters and said
    `truncated`, five `overflow` lines held the rest, and joined they were what had been sent. With the
    setting off the line has `run_config` `null` and the targets are still there.
- **Not recorded in version 1:** the other arguments that can hold free text (`tags`, `cursor`,
  `serializedMetadata`, `attributes`, `metadata`, `description`). The job name and the asset names of the
  other mutations are only what `targets` has.
- **Nothing is lost to a cut** (decided 2026-12-03). A line has to stay small: a container runtime splits a
  line at about 16 KB (as far as I know; not tried here), and a collector or a store has its own limit. So
  every string is cut to 256 characters, `error_message` to 200, `targets` to 100 entries, `run_config` to
  8 KB. Each cut field is named in `truncated`, and **what was cut is written whole as `overflow` lines**:
  the JSON text of the original value (a string, or the array of `targets`) in chunks of 4096 characters,
  one line per chunk, with `request_id`, `index`, `field`, `part` (from 1), `parts`, `length` and `sha256`.
  A reader joins the chunks of one field in order, checks the hash, and parses the text to get the value
  back. The original value is written again in full (not only the rest), so that a chunk never needs the line
  that it was cut from.
- **A line is also bounded by its written length** (12 KB, below the 16 KB of a runtime). The limits above
  count characters, but a line is written as ASCII, where a non-ASCII character is 6 characters and an emoji
  12, so a hostile line could be many times their sum (tried: every field at its limit, as emoji). When a
  line is over 12 KB, the **largest field is moved whole to `overflow` lines first**, then the next, and the
  line keeps only its start (16 characters; 5 targets of 32 characters). `truncated` names every field that
  was moved. The `request_id` is never shortened, because the `overflow` lines find their line by it.
- **The bound on that:** a value whose JSON text is longer than 1 MiB is not written out. One `overflow` line
  with `part` and `parts` 0, its `length` and its `sha256` says that it existed and how large it was. The
  size of a request is limited upstream of this anyway (D6).
- **The error message is kept whole too** (decided 2026-12-03; it was cut to 200 characters and its rest
  dropped, because it can hold a secret). A message can carry a connection string, as a run config can carry a
  password, and Dagster itself shows both; keeping a secret out of them is a matter of operation, as it is
  for the run config. The main line holds the first 200 characters, so that a message can be searched (`LIKE`) without joining
  the `overflow` lines. A line is not made to be read by eye: the records are searched in a query engine
  (Athena, DuckDB; the `overflow` lines join back with `string_agg(chunk, '' ORDER BY part)`, tried in DuckDB),
  and one line per mutation, flat, with arrays for `targets` and `truncated`, is the shape that suits it.
- In `enforce`, also the role and allowed/denied.

### Linking a person to a run

The point is to answer "who started this run". The response of `launchRun` and of the like holds the
id of the run it made (in the `…Success` type), so **the gate reads the response of a mutation** and
writes the run id (or the backfill id) into the same line, to be joined with the event log of Dagster.

- A response is keyed by the **alias** if the query used one, so the gate keeps `alias → mutation name`
  from the query and looks each result up by its key.
- What is taken from a response: the `__typename` of each result, ids (`runId`, `backfillId`), and whether
  there are `errors`. **Never the whole response** (it can hold a run's config). The message of an error is
  kept: the first 200 characters in the line, and the whole message in `overflow` lines (see "What a line
  says"); it is what one looks for after a failure.
- GraphQL answers with 200 when it fails, so success is read from the body, not from the status.
- A response is read only for mutations and the REST posts, up to a size limit of **1 MB** (a larger one is
  recorded as `response_too_large`; the limit is a setting), and the body is passed on unchanged. The gate
  sends `Accept-Encoding: identity` to the webserver, so that a response is not compressed and can be read;
  the webserver and the gate are on the loopback, so nothing is lost. The sources of Dagster (main,
  2026-12-01) have no compression middleware for GraphQL (only the debug-file download is gzipped);
  tried on 2026-12-07 on 1.13.31 (an introspection answer of 134 KB, asked with `Accept-Encoding` `gzip`, `identity` and
  `gzip, deflate, br, zstd`): never compressed, no `Content-Encoding`, the same length each time;
  an integration test checks that on each supported version, and a response that is compressed anyway is
  recorded as `unreadable`, not decoded. A response that arrives in chunks is buffered up to the limit.
  (decided 2026-12-01)
  - **Built 2026-12-03.** The events of a request are made before it is sent (the plan), the answer is read
    only when the plan holds a mutation or a REST post, and the events are completed from it. A read-only query
    and everything else is streamed as it comes. The limit is `DAGSTER_ACCESS_GATE_MAX_RESPONSE` (1 MiB).
  - An answer that is read is passed on whole and unchanged, its headers too (several `Set-Cookie` included).
    One that is **over the limit** (by its `Content-Length`, or because it grows past it) is passed on whole:
    what was already taken and the rest are streamed one after the other. The line says `outcome` `unknown` and
    `reason` `response_too_large`. One that is **compressed** is not decoded and not read: `response_compressed`.
    One that is **not JSON**: `response_not_json`. A request that the gate answered itself because the upstream
    did not (502, 504): `no_response`. `outcome` is `unknown` in all of these; the targets of the request stay.
  - **A result is found by the key the response uses**, which is the alias when the query gave one. From it the
    gate takes the `__typename`, the message of an error, and every `runId` and `backfillId` (at most eight
    levels deep and 1000 of them; nothing else). An error with a `path` belongs to the mutation that it names;
    one without a path belongs to every mutation of the request. A run that is already a target is not added
    twice. `outcome` is `success` or `error` by how the result type ends (`Success`, `Accepted`, `Result`;
    `Error`, `Failure`, `Invalid`, `NotFound`, `NotSupported`, `Conflict`), and a test fails when a result type
    of the installed Dagster is neither (a person looks at a new one). A result that is a boolean worked; one
    that says nothing of its type and has no id is `unknown`.
  - **A REST post** is a success below 400 and an error from 400, with the `error` of the answer as the message.
  - **Tried against a real `dagster-webserver` 1.13.31** with a small job: `launchRun` gave `LaunchRunSuccess`
    and the run id of the line was the one the client got; a launch with a run config that does not validate
    gave `error` and `RunConfigValidationInvalid`; `deleteRun` gave `DeletePipelineRunSuccess` with the same
    run id as a target, so a launch and its deletion are joined by `run:<id>`.
- A stronger way, **not in v1:** the gate adds the user as a tag of the run (`executionMetadata.tags`), so
  that the run itself says who started it, in the UI too. It rewrites a request, and a tag that the user
  sent has to be overwritten. Only after the rest is trusted.

### What is not logged

- **GraphQL `variables` and bodies are never logged as they are** (a run's config can hold secrets): the
  names, the ids, the categories.
- Reads (the UI polls), unless an option says otherwise.

### Keeping it

- A line has an email address: **the retention, and who can read it, are decided by the one who
  deploys** (ClickHouse `TTL`, grants). Said in the README.
- **open:** the level of loss that is acceptable (stdout is lost when the collector is down; a file that is
  tailed is safer).
- **Tamper evidence is out of v1** (dagster-authkit has a request for it, closed). What the gate does is
  to make a forged line impossible (every line is built with a JSON serializer, so that a user's text
  cannot add a line or a field). What happens after stdout is the business of the deployment, and the README
  recommends: an INSERT-only ClickHouse user for Fluent Bit, read-only users for readers, TLS between them,
  and a second copy in object storage with object lock. See `threat-model.md`.

## Categories, and roles for the day of `enforce`

`mutations.json` says, for each GraphQL mutation of the webserver, its **category** and the **role** it
needs. It is data, so that anything can read it. The roles are those of Dagster+ and of dagster-authkit,
hierarchical: VIEWER (10) < LAUNCHER (20) < EDITOR (30) < ADMIN (40), and are used only in `enforce`.
The role of a user then comes from the **configuration** (the name of the claim, a map from group to
role, optional per-user entries, a default that is **deny**; the highest role of several groups).

- A mutation that is not in the table is category `other` and needs **ADMIN**.
- The table is the **union** of the mutations of the Dagster versions that are supported. A name that
  the running Dagster does not have is harmless.
- **Where the roles come from (D13, decided 2026-12-04): Dagster+ is the authority.** In this order:
  1. The page [User roles and permissions](https://docs.dagster.io/deployment/dagster-plus/authentication-and-access-control/rbac/user-roles-permissions) of Dagster+, read on 2026-12-04 (it shows "Latest (1.13.31)" and no
     date). "Launch, re-execute, terminate, and delete runs of jobs": Launcher and up. "Start and stop" schedules (and a
     second row, linked to sensors), "Wipe assets", "Add dynamic partitions", "Reload code locations and workspaces":
     Editor and up. The page prints one more row, "Launch and cancel schedules" (Launcher and up), whose meaning is not
     clear; it is not used.
  2. The changelog of Dagster, 1.8.9, under "Dagster Plus": a bug was fixed in which "users with Launcher permissions for a
     particular code location were not able to cancel backfills". So a Launcher cancels backfills.
  3. **Which permission a mutation asks for is in the code of Dagster itself**: `Permissions` in
     `dagster._core.workspace.permissions` (21 of them) and the `assert_permission_*` calls of the mutations. The roles of
     Dagster+ are sets of these permissions, so a role of the page applies to every mutation that asks for that
     permission. That gives, for example: `shutdownRepositoryLocation` asks for `RELOAD_REPOSITORY_LOCATION`, so it is
     EDITOR like a reload; `launchMultipleRuns` calls `launchRun` for each run, so it is LAUNCHER; `resetSchedule` asks for
     `START_SCHEDULE` and `STOP_RUNNING_SCHEDULE`, so EDITOR; `deleteRun` and `deletePipelineRun` ask for
     `DELETE_PIPELINE_RUN`, so LAUNCHER. `logTelemetry` and `setNuxSeen` ask for nothing: any user who has a role.
  4. **Where Dagster+ says nothing**, the role is the most restrictive that fits, and it is **not verified**: the
     permissions `LAUNCH_PARTITION_BACKFILL` (so launching, resuming and re-executing a backfill), `SCHEDULE_DRY_RUN`,
     `SENSOR_DRY_RUN`, `UPDATE_SENSOR_CURSOR`, `REPORT_RUNLESS_ASSET_EVENTS` (and `reportAssetCheckEvaluations`),
     `TOGGLE_AUTO_MATERIALIZE` and `EDIT_CONCURRENCY_LIMIT` are EDITOR, and the two for the components (a feature that is
     only in Dagster+) are ADMIN. It is odd that a Launcher may cancel a backfill and not launch one; the page is silent
     and the changelog says only the first. To be checked against a real Dagster+ if there is a way.
  5. [dagster-authkit](https://github.com/maltzsama/dagster-authkit/blob/134f32959b1b5ed7dc8cf2fa82ac520ed9c55953/dagster_authkit/auth/backends/base.py) is **only a second opinion**; where it differs, Dagster+ wins. It differs on: reloading a
     code location (Admin there), shutting one down (Admin), `launchMultipleRuns` (Editor), and cancelling a backfill (Editor);
     it has no `reportAssetCheckEvaluations`, `setNuxSeen` or the components.
  - Two tests keep the table honest: `EXPECTED_ROLES` lists the role of every mutation, written out; and a second test
    reads, from the installed Dagster, the permissions that each mutation asks for, takes the highest role of them from
    `PERMISSION_ROLES`, and compares. A permission that Dagster adds and that `PERMISSION_ROLES` does not list fails a
    test, so that a person decides its role and looks in the page again.
- **Who gets which role, and what a request needs (built 2026-12-04, and in the path of a request the same day).** `roles.py`, `proxy.py` (the path of a request), `refusals.py` (the answers and the lines of a refusal), `http_forward.py` and `websocket_forward.py` (the forwarding).
  `RoleMap` holds the map from group to role, the map from user (the subject, exactly, or the email, without regard to
  case) to role, and an optional default role for everybody who is identified. The highest role that applies wins, and
  an entry never lowers another. `judge` takes the events of a request and the role (or none) and says whether it may go
  on, and what was refused: a user with **no role is refused for everything**; **reading needs the lowest role**; a
  mutation needs the role of the table, and one that the table does not know needs ADMIN; a REST post that reports an
  asset event needs EDITOR; **a request with a mutation that is not allowed is refused whole**; a request that cannot be
  read is refused for every role. Settings: `DAGSTER_ACCESS_GATE_MODE` (`audit-only` by default, or `enforce`),
  `..._ROLES_GROUPS` and `..._ROLES_USERS` (`name=ROLE,name=ROLE`; the role is what follows the last `=`, so a name may
  hold one and may not hold a comma), `..._DEFAULT_ROLE`. In `enforce` the gate **does not start** if nobody can get a
  role, or if a group map is set and `JWT_GROUPS_CLAIM` is not. A wrong entry is refused in `audit-only` too.
  **In the path of a request:** after the identity, the gate plans the events of the request, takes the role of the user
  and, in `enforce`, asks `judge`. If it is not allowed, nothing is sent on: the answer is `403 Forbidden` with no
  reason, and each event that was refused is a line with `event_type` `refused`, the `role`, the `required_role`,
  `allowed: false` and **no `outcome`** (it did not run); a request that has no event of its own (a read, with no role)
  gets one line of its own. The events that were allowed in a request that is refused whole are not written: they did
  not run. A WebSocket without a role is closed (1008) before the webserver is reached. In `audit-only` the gate passes
  everything and **rehearses**: every line carries `role`, `required_role` and `allowed`, which say what `enforce` would
  have done; they are `null` when no role is configured, because `allowed: false` on every line would say something
  that nobody decided. Tested with the corpus of S1 (a viewer never gets a mutation through; a role one step below the
  one needed is refused and the role needed is passed on), with every mutation of the table in each of the four ways that
  Dagster reads a query, and against a real `dagster-webserver` 1.13.31.
- **Version drift** is absorbed in three places: the table (a union, an unknown one still recorded), a CI
  test that fails when the installed Dagster has a mutation that the table does not know (run on the newest
  and on the oldest supported Dagster, on a schedule), and an integration test of the behaviour of a real
  webserver. At start, the gate may read `/server_info` and the schema of the webserver and warn about
  a mutation that is not in the table and about a version newer than the ones tested. **open.**
- **open:** an external role resolver (the gate sends the identity to a URL and gets a role). Not in v1.

## Tests

0. **Dagster as the oracle of how a request is read** (CI only, never at run time: the image does not
   contain Dagster). `GraphQLServer.graphql_http_endpoint` of the installed Dagster is run verbatim on
   a class whose `execute_graphql_request` records `(query, variables, operation_name)` instead of
   executing; a corpus of requests (Content-Type variants and the substring match, the query string vs the
   body, repeated `query` parameters, repeated JSON keys, `GET`, a list) goes through it and through the
   gate, and **any difference in what is read fails the build**. Tried on 2026-12-01 (Dagster 1.13.31):
   it works, and it showed that `POST` with `text/plain` and `?query=…` is read from the URL, that the
   last of repeated `query` parameters and the last repeated JSON key win. Run on every supported
   Dagster. As a second alarm, the hash of the source of `graphql_http_endpoint` is kept per version, and
   a change fails the build until someone has looked at it. **Built 2026-12-05:** `tests/test_dagster_endpoint.py` and
   `tests/dagster_endpoint_hashes.json` (1.13.31 and 1.13.32 recorded, with an identical source), run by the workflow
   `dagster-watch.yml` on the oldest supported and on the newest Dagster, every Monday and on request. A version with
   no record fails the same way as a changed one.
1. Unit: reading a request and a response (the cases above, with the odd shapes first; aliases; a result
   that is an error).
2. The table is complete for the installed Dagster (a CI that runs on a schedule).
3. Integration: a real `dagster-webserver` behind the gate. A run is launched and **the line carries its
   run id**, on each supported version; the behaviours above (WebSocket, headers, the REST posts) are
   checked too.
4. Compose: gate + webserver, the lines written to a file and queried with DuckDB (this is the one that
   CI runs); a second profile with Fluent Bit + ClickHouse for the demo. In both, "who started this run"
   is answered by a query.

## Prior art

- `dagster-webserver --read-only` turns every mutation off for everybody. Enough when no role is needed.
- **dagster-authkit** (Apache-2.0): the same four roles, mutation by GraphQL AST, but it **patches the
  webserver in process**, owns users, passwords, sessions and LDAP, and logs to stdout (login attempts,
  access decisions). Its patch has broken on Dagster upgrades (CSP, sync/async, 1.13.8). Its Redis
  sessions are not revoked when a role changes (an open issue). It has service tokens, a Helm chart and an
  image. As far as was read, it does not record the result of a mutation or the run it made.
- oauth2-proxy and the like: authentication only, no record of what was done.
- The request for authentication and RBAC in Dagster itself: dagster-io/dagster#2219 (open since 2020).

## Open questions

1. ECS or EKS first (the examples differ).
2. Machine clients on an ALB (see above).
3. `trusted-headers` as an opt-in source later, if people who use Authelia ask for it; it would
   refuse to start unless the gate can be shown to be reachable through the proxy only.
4. The downloads (`/download_debug`, `/logs`): audited or not.
5. The role resolver by URL (for `enforce`).
6. The license (the authors of dagster-authkit used Apache-2.0).
7. The threat model: a first draft is in `threat-model.md` (who attacks through which path). For
   `audit-only` the question is how a record gets a hole in it; for `enforce`, how a gate is bypassed.
   Read it and decide the open items before more code.
