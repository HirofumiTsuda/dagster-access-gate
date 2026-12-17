# dagster-access-gate

[![CI](https://github.com/HirofumiTsuda/dagster-access-gate/actions/workflows/ci.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-access-gate/actions/workflows/ci.yml)
[![Dagster watch](https://github.com/HirofumiTsuda/dagster-access-gate/actions/workflows/dagster-watch.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-access-gate/actions/workflows/dagster-watch.yml)
[![Image scan](https://github.com/HirofumiTsuda/dagster-access-gate/actions/workflows/image-scan.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-access-gate/actions/workflows/image-scan.yml)
[![CodeQL](https://github.com/HirofumiTsuda/dagster-access-gate/actions/workflows/codeql.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-access-gate/actions/workflows/codeql.yml)
[![Version](https://img.shields.io/github/v/tag/HirofumiTsuda/dagster-access-gate?label=version)](https://github.com/HirofumiTsuda/dagster-access-gate/tags)
[![Image on GHCR](https://img.shields.io/badge/ghcr.io-dagster--access--gate-2496ED?logo=docker&logoColor=white)](https://github.com/HirofumiTsuda/dagster-access-gate/pkgs/container/dagster-access-gate)
[![Python 3.11 to 3.14](https://img.shields.io/badge/python-3.11%20to%203.14-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![License: MIT](https://img.shields.io/github/license/HirofumiTsuda/dagster-access-gate)](LICENSE)

**Know who did what in Dagster OSS, and decide who may do what.**

Dagster OSS, the open-source and self-hosted Dagster (its web UI, `dagster-webserver`, used to be called Dagit), has no
authentication, no access control, and no record of who launched a run, who stopped it, or who turned a schedule on. Dagster+, the paid cloud
product, has an audit log (on the Pro plan) and roles; Dagster OSS has neither.
`dagster-access-gate` is a small reverse proxy that you put in front of `dagster-webserver`. Run it as a container next
to the webserver (in the same pod or task), or as a Deployment of its own. It does not change or patch Dagster.

It adds **authentication** (a request with no verified identity is refused), an **audit log** and **role-based access
control (RBAC)** to Dagster OSS. The identity comes from the SSO or OIDC login you already have: any login that puts a signed JWT
in a header. Only an AWS ALB with Cognito was tried on a real login; oauth2-proxy, Google IAP and Cloudflare Access send such a header too,
but have not been tried here. The gate has no user database and no passwords.

![A viewer is refused a reload, an editor is let through, and a launcher starts a run that the record names](docs/demo/demo.gif)

The [Compose example](examples/compose/README.md) above, run for real: the output is what the gate answered. The
[steps to make it again](docs/demo/README.md) are in the repo.

| | What you get | State |
|---|---|---|
| **Audit log** | One JSON line for each mutation: who, what, on which job, run, schedule or asset, with what config, and how it ended, including the id of the run that a launch made. You can search it with DuckDB or Athena. | works |
| **Login with the identity provider you already have** | The user comes from a signed JWT that your login sends in a header (logins such as Google IAP, Cloudflare Access or oauth2-proxy do). The gate checks it against the public keys of the issuer. It has no user database and no passwords. A request with no verified identity is refused. | works with a mock issuer; the AWS ALB source was tried once on a real ALB with Cognito (2026-12-08; see [Behind an ALB](#behind-an-aws-alb)); **no other real login is tried** |
| **Role-based access control** | Refuse a request when the role of the user is not enough, for example: everybody can look, launchers can launch and stop runs, editors can start and stop schedules and reload a code location. Each of the 41 mutations of Dagster 1.13.31 already has its category and the role it will need in a table, and a test fails when Dagster adds one that the table does not know. | works (`enforce`); tried against a real `dagster-webserver` 1.13.31 with a mock issuer; **the roles that Dagster+ does not state are not verified** |

**Status: early (0.3.0).** The audit log and the login work, and were tried against a real
`dagster-webserver` 1.13.31 with a mock identity provider, and the `alb` source once on a real ALB with Cognito. The image is published (`ghcr.io/hirofumitsuda/dagster-access-gate:0.3.0`,
signed; [releases](https://github.com/HirofumiTsuda/dagster-access-gate/releases)), and so is the package on [PyPI](https://pypi.org/project/dagster-access-gate/) (`pip install dagster-access-gate`). See
[What is tried and what is not](#what-is-tried-and-what-is-not).

## The family

| Project | Does |
| --- | --- |
| [`dagster-otel`](https://github.com/HirofumiTsuda/dagster-otel) | Traces: a span per op/asset step, and log lines that carry the trace id, with an explicit `@traced()` decorator. |
| [`opentelemetry-instrumentation-dagster`](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster) | The same traces with no `@traced()` in your code: it applies `dagster-otel` to your decorators for you. |
| [`dagster-prometheus-exporter`](https://github.com/HirofumiTsuda/dagster-prometheus-exporter) | Metrics: run counts and durations, schedules and sensors, asset status. It polls Dagster's GraphQL API, so it needs no change to your pipeline. |
| **dagster-access-gate** (this one) | Who did what: an audit log and role-based access control for Dagster OSS, as a reverse proxy in front of `dagster-webserver`. The user comes from your SSO login (JWT/OIDC), and Dagster is not changed. |

## Contents

- [Motivation](#motivation)
- [How it works](#how-it-works)
- [What a line says](#what-a-line-says)
- [Run it](#run-it)
- [Roles](#roles)
- [Collect the lines](#collect-the-lines)
- [Find who did what](#find-who-did-what)
- [What it covers, and what it does not](#what-it-covers-and-what-it-does-not)
- [What is tried and what is not](#what-is-tried-and-what-is-not)
- [Roadmap](#roadmap)
- [Develop](#develop)
- [License](#license)

## Motivation

Dagster OSS has no authentication, so anybody who can reach the webserver can do everything in it. Two problems
follow, and they are why this exists.

1. **Nobody can say who did what.** A run was launched with the wrong config, a schedule was turned off, a run
   was deleted, a code location was reloaded. Dagster keeps the run, not the person. The tags on a run that the
   daemon starts (`dagster/schedule_name` and the like) say *what* started it, not *who*. The webserver does not
   know who is typing. An audit log answers the questions that come after an incident: who launched this run, who
   stopped it, who turned this schedule on, with what config, and how it ended.
2. **Everybody who gets in can do everything.** A person who should only look can launch, stop or delete runs,
   switch schedules and sensors, and reload a code location. Dagster+ has roles for this. OSS has none. Role-based
   access control means: refuse a mutation when the role of the user is not enough.

A login that only says "who" is half of each answer. Some projects add a login by wrapping the webserver
(for example [dagster-authkit](https://github.com/maltzsama/dagster-authkit)). This gate takes another path: it
**sits in front of the webserver and does not change Dagster**, it takes the user from the login you already have
(a JWT), and it keeps no users, no passwords and no sessions. The audit log comes first because it is useful on
its own and everything else rests on it: to refuse a mutation by role, the gate has to read each request the way
Dagster reads it and know who sent it, and that is the part that is built and tested.

## How it works

```mermaid
flowchart LR
    user(["browser / client"])
    login["login in front<br/>ALB, IAP, oauth2-proxy ...<br/>puts a signed JWT in a header"]
    subgraph gate["dagster-access-gate :8080"]
        direction TB
        verify["verify the JWT<br/>(public keys of the login)"]
        read["read the GraphQL request<br/>the way Dagster reads it"]
        judge{"role enough?<br/>(enforce)"}
        verify --> read --> judge
    end
    dagster["dagster-webserver"]
    out[("stdout<br/>one JSON line<br/>per mutation")]
    store[("your collector<br/>and store<br/>DuckDB, Athena ...")]

    user --> login
    login -- "request + JWT" --> verify
    verify -. "no identity: 401" .-> user
    judge -- "yes" --> dagster
    judge -. "no: 403" .-> user
    gate -.-> out --> store
```

What happens to a request that launches a run:

```mermaid
sequenceDiagram
    participant U as user (through the login)
    participant G as dagster-access-gate
    participant D as dagster-webserver
    U->>G: POST /graphql, launchRun, with the JWT
    G->>G: verify the JWT, read the request, take the role
    alt the role is not enough (enforce)
        G-->>U: 403 Forbidden
        Note over G: line "refused": who, role, required_role
    else allowed
        G->>D: the request, without the token
        D-->>G: LaunchRunSuccess, with the run id
        G-->>U: the answer, unchanged
        Note over G: line "mutation": who, run id, outcome
    end
```

- The login in front of the gate (not the gate) signs in the user and sends a **JWT**. The gate checks its
  signature with the public keys of that login, and takes the user from it. It has no users, no passwords, and no sessions.
- A request with no verified identity gets **401**. `GET /health` is the one path that is open.
- The request is passed on to the webserver unchanged, except that the header with the token is not passed on.
- The gate reads each GraphQL request the way Dagster reads it, names the mutations in it (behind an alias or a
  fragment too), and writes a line after the answer is known. It reads the answer to find the id of the run that a launch made.
- A read-only query and a page of the UI leave no line.
- **Where to run it.** In the same pod or task as the webserver, with the webserver on `127.0.0.1`: then the gate is the only
  way in, and nothing else is needed (the Docker Compose example does this). Or as a Deployment of its own in front of the Service of
  the webserver: then the webserver must accept the gate only (a NetworkPolicy), because the official Dagster Helm chart starts the
  webserver on `0.0.0.0` and cannot be told otherwise.

## What a line says

One line is one JSON object on one line of stdout, for each mutation. A launch looks like this:

```json
{"schema_version":1,"event_type":"mutation","time":"2026-12-04T00:08:55.664Z","request_id":"188285ea9d164d85a8497a6f2ff40ddb","mode":"audit-only","role":null,"required_role":null,"allowed":null,"sub":"u-alice","email":"alice@example.com","peer_ip":"127.0.0.1","forwarded_for":null,"method":"POST","path":"/graphql","http_status":200,"index":0,"operation":"launchRun","alias":null,"operation_name":null,"category":"launch","outcome":"success","result_type":"LaunchRunSuccess","error_message":null,"targets":["job:demo/__repository__/demo_job","run:fbf28b0c-b62a-4079-8cae-11a8cac53075"],"detail":null,"run_config":"{\"ops\":{\"hello\":{\"config\":{\"n\":7}}}}","truncated":[],"reason":null}
```

- `sub`, `email`: the verified user. `operation`, `alias`, `category`: what was done.
- `targets`: what it acted on, as `kind:name` (`run:`, `job:`, `schedule:`, `sensor:`, `asset:`, `backfill:` ...).
  For a launch it includes the id of the run that was made. `detail` holds a short change such as `paused=true`.
- `outcome` (`success`, `error`, `unknown`), `result_type`, `error_message`: how it ended.
- `run_config`: the run config of a launch (it can be turned off).
- One mutation is one line, so a request with two mutations writes two lines with the same `request_id`.
- `role`, `required_role`, `allowed`: the role of the user, the role that the event needed, and whether it was enough.
  In `audit-only` nothing is refused, and they say what `enforce` **would** have done. They are `null` when no role
  is configured.
- A request with no verified identity is a line with `event_type` `unauthenticated` and a `reason`, and **no name**.
- A request that `enforce` refused for the role is a line with `event_type` `refused` (and the `operation` that was
  not allowed), `http_status` 403 and **no `outcome`**: it did not run.
- A value that is too long for a line is cut, named in `truncated`, and **written whole in extra lines**
  (`event_type` `overflow`, in chunks), so nothing is lost. A line is never longer than about 12 KB.

The fields and the rules are in [`docs/design.md`](docs/design.md) ("What a line says").

## Run it

From a try-out to your own cluster: the [Compose example](#try-it-with-docker-compose), [the image](#as-an-image), [the package from PyPI](#from-pypi), or [the source](#from-source).

### Try it with Docker Compose

[`examples/compose`](examples/compose/README.md) runs a Dagster webserver, the gate in front of it and a mock identity
provider with one command, and shows what each role can do and the lines it writes.

### As an image

The image is on GHCR, for `linux/amd64` and `linux/arm64`, with the tags `0.3.0`, `0.3` and `latest`. In production, pin the
digest, not a tag.

```bash
docker run --rm --read-only --cap-drop ALL -p 8080:8080 \
  -v /etc/gate/idp-public.pem:/keys/idp-public.pem:ro \
  -e DAGSTER_ACCESS_GATE_UPSTREAM=http://webserver:3000 \
  -e DAGSTER_ACCESS_GATE_JWT_KEY_FILE=/keys/idp-public.pem \
  -e DAGSTER_ACCESS_GATE_JWT_ISSUERS=https://idp.example.com \
  -e DAGSTER_ACCESS_GATE_JWT_AUDIENCES=dagster \
  ghcr.io/hirofumitsuda/dagster-access-gate:0.3.0
```

To build it yourself, `docker build -t dagster-access-gate .` and use that name in the command above.

The image is signed by the workflow that built it (keyless, with [cosign](https://github.com/sigstore/cosign)). To check that
it is the one that this repository's workflow pushed for a tag:

```bash
cosign verify ghcr.io/hirofumitsuda/dagster-access-gate:0.3.0 \
  --certificate-identity-regexp '^https://github.com/HirofumiTsuda/dagster-access-gate/.github/workflows/docker-publish.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

The image is about 85 MB (Alpine, Python 3.13, no pip), runs as user 10001 with no shell, and writes nothing, so the file
system can be read-only. It has a health check (`GET /health`). The configuration is the environment variables below.
`scripts/check-image.sh IMAGE` is what CI runs: it starts the image read-only with no capabilities and checks `/health`, the
user, a refusal that is one JSON line on stdout, and that the gate will not start with no identity.

### From PyPI

The package is on [PyPI](https://pypi.org/project/dagster-access-gate/), for Python 3.11 to 3.14. Put it in its own virtual environment, not in the one that runs Dagster, so that its dependencies cannot change Dagster's.

```bash
python -m venv /opt/gate && /opt/gate/bin/pip install dagster-access-gate==0.3.0

export DAGSTER_ACCESS_GATE_UPSTREAM=http://127.0.0.1:3000          # the webserver
export DAGSTER_ACCESS_GATE_JWT_KEY_FILE=/etc/gate/idp-public.pem   # or ..._JWKS_URL=https://idp.example.com/keys
export DAGSTER_ACCESS_GATE_JWT_ISSUERS=https://idp.example.com
export DAGSTER_ACCESS_GATE_JWT_AUDIENCES=dagster

/opt/gate/bin/dagster-access-gate     # the same as python -m dagster_access_gate
```

It is the same gate as the image: same settings, same audit lines on stdout. Pin the version, as with the image. If you start it with no identity configured, it refuses and says what is missing.

### From source

It runs on Python 3.11 to 3.14 (the tests run on all four in CI, and the image uses 3.13), and needs [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/HirofumiTsuda/dagster-access-gate.git && cd dagster-access-gate
uv sync

export DAGSTER_ACCESS_GATE_UPSTREAM=http://127.0.0.1:3000          # the webserver
export DAGSTER_ACCESS_GATE_JWT_KEY_FILE=/etc/gate/idp-public.pem   # or ..._JWKS_URL=https://idp.example.com/keys
export DAGSTER_ACCESS_GATE_JWT_ISSUERS=https://idp.example.com
export DAGSTER_ACCESS_GATE_JWT_AUDIENCES=dagster

uv run dagster-access-gate     # listens on 0.0.0.0:8080; the audit lines go to stdout
```

### Before you rely on it

The gate **does not start** without a way to tell who a request is: the keys, at least one issuer, and at
least one audience. It also refuses an algorithm that is `none` or HMAC, a keys URL that is not https (the
loopback excepted), and a key file that is missing, is not a key, or holds a private key.

The webserver should listen on the loopback only (`dagster-webserver -h 127.0.0.1`), in the same pod or task,
so that the gate is the only way to it. The official Dagster Helm chart cannot do this (it starts the webserver on `0.0.0.0`):
there, the other ways in have to be closed by a NetworkPolicy.

### Settings

| Variable | Default | |
|---|---|---|
| `DAGSTER_ACCESS_GATE_UPSTREAM` | (required) | the origin of the webserver |
| `DAGSTER_ACCESS_GATE_HOST`, `..._PORT` | `0.0.0.0`, `8080` | where the gate listens. **In Kubernetes**, a Service named `dagster-access-gate` makes Kubernetes set `DAGSTER_ACCESS_GATE_PORT=tcp://...` in the pods, and the gate refuses to start: set `enableServiceLinks: false` on the pod, or name the Service otherwise |
| `DAGSTER_ACCESS_GATE_IDENTITY` | `jwt` | where the user comes from: `jwt` (a header with a JWT) or `alb` (an AWS ALB, see below) |
| `DAGSTER_ACCESS_GATE_JWT_JWKS_URL` or `..._KEY_FILE` | (one is required) | the public keys: a JWKS URL, or a JWKS or PEM file |
| `DAGSTER_ACCESS_GATE_JWT_ISSUERS`, `..._AUDIENCES` | (required) | accepted `iss` and `aud`, separated by commas; any of them will do |
| `DAGSTER_ACCESS_GATE_JWT_HEADER` | `Authorization` | the header with the token (a `Bearer ` prefix is taken off) |
| `DAGSTER_ACCESS_GATE_JWT_ALGORITHMS` | `ES256,RS256` | only ES/RS/PS algorithms are allowed |
| `DAGSTER_ACCESS_GATE_JWT_LEEWAY` | `30` | seconds of clock difference that are accepted |
| `DAGSTER_ACCESS_GATE_JWT_SUBJECT_CLAIM`, `..._EMAIL_CLAIM`, `..._GROUPS_CLAIM` | `sub`, `email`, (none) | the names of the claims (the `alb` source reads these too) |
| `DAGSTER_ACCESS_GATE_ALB_ARN` | (required with `alb`) | the ARN of the load balancer |
| `DAGSTER_ACCESS_GATE_ALB_KEYS_URL` | the keys of the region of the ARN | only to point at a test endpoint; https, or http on the loopback |
| `DAGSTER_ACCESS_GATE_MODE` | `audit-only` | `enforce` refuses what the role does not allow; `audit-only` only records what it would refuse |
| `DAGSTER_ACCESS_GATE_ROLES_GROUPS`, `..._ROLES_USERS` | (none) | `name=ROLE,name=ROLE`: a role for a group, or for a user (the `sub`, or the email in any case) |
| `DAGSTER_ACCESS_GATE_DEFAULT_ROLE` | (none) | the role of everybody who is identified |
| `DAGSTER_ACCESS_GATE_RECORD_RUN_CONFIG` | `true` | record the run config of a launch |
| `DAGSTER_ACCESS_GATE_MAX_RUN_CONFIG` | `8192` | characters of it in the line (the rest goes to `overflow` lines) |
| `DAGSTER_ACCESS_GATE_MAX_RESPONSE` | `1048576` | the most of an answer that is read to find the run id |
| `DAGSTER_ACCESS_GATE_ALLOW_SIMPLE_MUTATIONS` | `false` | in `enforce`, a mutation must be a `POST` of `application/json` or `application/graphql`; one sent by `GET` is refused with 405 and one in any other type with 415, each with a line. `true` lets them through (the role still counts). See "A page on another site" below |
| `DAGSTER_ACCESS_GATE_MAX_REQUEST_BODY` | `1048576` | the most of a request body that is taken in (bytes). A larger one is refused with 413 and a line (`unreadable`, `body_too_large`), in `audit-only` too |
| `DAGSTER_ACCESS_GATE_REQUEST_BODY_TIMEOUT` | `30` | seconds that a body may take to arrive; 408 and a line (`body_timeout`) after that. It does not limit the answer of the webserver, so a slow launch is not cut |

### On Kubernetes

[`examples/helm`](examples/helm/README.md) puts the gate in front of the webserver of the **official** Dagster Helm chart, as a Deployment of its own or as a container of the
pod of the webserver, with Fluentd on the nodes to collect the lines. **Read it before you rely on it**: the chart starts the webserver on `0.0.0.0` and cannot be
told otherwise, so a NetworkPolicy is what keeps the gate the only way in, and a Service named like the gate breaks it unless `enableServiceLinks` is off. Both forms are
checked on kind in CI.

### Behind an AWS ALB

An ALB with `authenticate-oidc` or `authenticate-cognito` signs the claims of the user into `x-amzn-oidc-data`. Set `DAGSTER_ACCESS_GATE_IDENTITY=alb` and
`DAGSTER_ACCESS_GATE_ALB_ARN` (the ARN of the load balancer). The gate checks the signature (ES256) with the key that the region of the ARN serves for the `kid`, and that the
`signer` of the token **is that ARN**, so that a token of any other load balancer is refused before a key is fetched. The `kid` is checked to be the shape of a UUID
before it makes a URL. The `JWT_JWKS_URL`, `..._KEY_FILE`, `..._ISSUERS`, `..._AUDIENCES`, `..._ALGORITHMS` and `..._HEADER` settings are refused with `alb`, so that none looks
in force when it is not. The unsigned `x-amzn-oidc-accesstoken` and `x-amzn-oidc-identity` are never used and are not passed on. GovCloud and China regions are not supported.

**Tried once on a real ALB (2026-12-08).** An ALB with `authenticate-cognito` in `ap-southeast-2`, a Cognito user pool with two users, the gate and a
`dagster-webserver` 1.13.31 in one ECS (Fargate) task, behind a self-signed certificate ([`examples/aws-ecs`](examples/aws-ecs)). The gate verified the signature
and the `signer` of `x-amzn-oidc-data`, took the user from `email` (roles were set with `..._ROLES_USERS`), refused a reload of a code location for a VIEWER (403, a `refused` line with
the `sub` and the `email`) and let an EDITOR do it (a `mutation` line). **Not tried:** groups (Cognito's UserInfo does not return `cognito:groups`, so roles by group did not
work there; this was not tried), `authenticate-oidc` with another provider, a machine client, a second region. The `alb` source is in the image from 0.2.0 on; **it is not in 0.1.0**. One thing is open: the documentation puts `exp` in the header of the token and some implementations read it from the payload, so the gate
reads both, requires one, and uses the earlier ([#5](https://github.com/HirofumiTsuda/dagster-access-gate/issues/5)). Close the other way in: the security group of the target
should accept the load balancer only.

### With Amazon Cognito

Use the **ID token** of a user pool with the `jwt` source. Something in front of the gate has to send it in a header
(a browser sends no token); a login proxy such as oauth2-proxy can be set to, which has not been tried here. Cognito on an ALB (`authenticate-cognito`) is the `alb` source above.

```bash
export DAGSTER_ACCESS_GATE_JWT_JWKS_URL=https://cognito-idp.<region>.amazonaws.com/<user-pool-id>/.well-known/jwks.json
export DAGSTER_ACCESS_GATE_JWT_ISSUERS=https://cognito-idp.<region>.amazonaws.com/<user-pool-id>
export DAGSTER_ACCESS_GATE_JWT_AUDIENCES=<the id of the app client>
export DAGSTER_ACCESS_GATE_JWT_ALGORITHMS=RS256
export DAGSTER_ACCESS_GATE_JWT_GROUPS_CLAIM=cognito:groups
export DAGSTER_ACCESS_GATE_ROLES_GROUPS="viewers=VIEWER,launchers=LAUNCHER,admins=ADMIN"   # your Cognito groups
```

The **access token is refused**: it names the app in `client_id` and has no `aud`, which the gate requires. A user in no
group is identified and has no role. **Tried with** moto and with AWS Emulator (a mock and a local emulator of Cognito), not
with a real user pool yet; the addresses above are from the AWS documentation, not from a run (tracked in
[#53](https://github.com/HirofumiTsuda/dagster-access-gate/issues/53)).

## Roles

The roles are those of Dagster+: VIEWER < LAUNCHER < EDITOR < ADMIN, and each includes the ones before it.
**A user with no role is refused for everything** but `GET /health`.

### How roles are assigned

The gate has **no list of users and no screen for roles**. A person gets a role in two places, and only the second is the gate's:

1. **At your identity provider.** Put the person in a group (Google Workspace, Okta, Entra ID, Keycloak and Cognito all have
   groups) and have the login put the groups in the token. This is where you add, move and remove people.
2. **In the settings of the gate.** Say which group means which role:

```bash
export DAGSTER_ACCESS_GATE_JWT_GROUPS_CLAIM=groups     # the claim of the token that holds the groups
export DAGSTER_ACCESS_GATE_ROLES_GROUPS="dagster-viewers=VIEWER,dagster-ops=LAUNCHER,dagster-data-eng=EDITOR,dagster-admins=ADMIN"
```

A person gets the **highest** role that applies:

| The person | The gate gives |
|---|---|
| is in a group of `ROLES_GROUPS` | the role of that group (the highest, for several groups) |
| is named in `ROLES_USERS` (by `sub`, or by email in any case) | that role |
| is identified, and `DEFAULT_ROLE` is set | the default role, for everybody |
| none of these | **no role**: refused for everything, even to look |

For example, everybody who is identified may look, the ops team may launch, and two people may do everything:

```bash
export DAGSTER_ACCESS_GATE_DEFAULT_ROLE=VIEWER
export DAGSTER_ACCESS_GATE_ROLES_GROUPS="dagster-ops=LAUNCHER"
export DAGSTER_ACCESS_GATE_ROLES_USERS="alice@example.com=ADMIN,bob@example.com=ADMIN"
```

**Changing a role.**

- *Move a person to another group at the provider.* It takes effect with their **next token**: the gate reads the groups from each
  token, so there is nothing to restart.
- *Remove a person.* The same, but their **current token stays valid until it expires** (`exp`, with 30 seconds of leeway): the
  gate keeps no session that it could cancel. A short life for the token at the login makes this short.
- *Change what a group means, or add a group.* Edit the settings and **restart the gate**: they are read at start.
- *Somebody who must never be locked out* (you, when the provider is down or the groups are wrong): name them in `ROLES_USERS`.

**Seeing who has which role.** There is no list. Each line of a mutation or of a refusal carries the `role` of the user (`null` when the
user has none), so the lines say who was seen, with which role. Reads leave no line, so a person who only looks is not in them:

```sql
SELECT sub, email, coalesce(role, '(no role)') AS role, count(*) AS events, max(time) AS last_seen
FROM read_json_auto('audit.jsonl', format = 'newline_delimited')
WHERE sub IS NOT NULL AND event_type IN ('mutation', 'refused')
GROUP BY sub, email, role
ORDER BY last_seen DESC;
```

**Where the groups come from** depends on the provider (what follows is from their documentation, not from a run against them).
`JWT_GROUPS_CLAIM` is the name of the claim, and the claim has to be **a list of strings**: anything else is read as no groups.

| Provider | Claim | Note |
|---|---|---|
| Okta, Keycloak | `groups` | add a groups claim (a mapper) to the token |
| Amazon Cognito | `cognito:groups` | in the ID token; see [With Amazon Cognito](#with-amazon-cognito) |
| Microsoft Entra ID | `groups` | the ids of the groups unless it is set up otherwise, and at most 200 in a token: past that the claim is left out, the gate sees **no groups**, and the person has no role |
| Google IAP | (none) | its signed header has the email and no groups: use `ROLES_USERS` with emails, or `DEFAULT_ROLE` |

Whoever can change the groups at the provider can change the roles.

### Turn it on in two steps

First run in `audit-only` (the default) with the roles set: nothing is refused, and each
line says `allowed: false` where `enforce` would refuse. Look at who would be refused, then set `MODE=enforce`.

```bash
# first: audit-only, and look at the lines with allowed=false; then:
export DAGSTER_ACCESS_GATE_MODE=enforce
```

In `enforce`, a refusal is a `403 Forbidden` that does not say why, and nothing reaches the webserver. A request with
several mutations is refused whole if one is not allowed. A request that cannot be read is refused for every role.
A WebSocket needs a role when it is opened. A mutation that the table does not know needs ADMIN. The gate **does not
start** in `enforce` if nobody could get a role, or if groups are mapped and `GROUPS_CLAIM` is not set.

### What each role may do

| Role | May do |
|---|---|
| VIEWER | look: the pages, read-only queries, subscriptions |
| LAUNCHER | launch, re-execute, terminate and delete runs (also several at a time), and cancel backfills |
| EDITOR | also: start, stop and reset schedules and sensors, launch backfills, wipe assets, report asset events, add or delete dynamic partitions, concurrency limits, reload or shut down code locations and workspaces |
| ADMIN | also: the components (a feature that is only in Dagster+) |

**Dagster+ is the authority.** The roles come from the page [User roles and permissions](https://docs.dagster.io/deployment/dagster-plus/authentication-and-access-control/rbac/user-roles-permissions) of Dagster+ and
from the changelog of Dagster (1.8.9), applied to the permission that the code of Dagster asks for in each mutation
(`dagster._core.workspace.permissions`). Where Dagster+ says nothing (launching a backfill, the dry runs,
concurrency limits, reporting asset events), the role is the most restrictive that fits, and it is marked **not verified**.
[dagster-authkit](https://github.com/maltzsama/dagster-authkit/blob/134f32959b1b5ed7dc8cf2fa82ac520ed9c55953/dagster_authkit/auth/backends/base.py) is only a second opinion.
The table is [`mutations.json`](src/dagster_access_gate/mutations.json), and the reasons are in
[`docs/design.md`](docs/design.md) ("Categories, and roles").

**If a role looks wrong to you, please say so.** Say a launcher is refused for something that Dagster+ lets a launcher
do. Open an issue with the name of the mutation and the role that you expected. In `audit-only` the lines with
`allowed: false` show who would be refused, and they are the place to start.

## Collect the lines

The gate writes each line to its standard output and nothing else: it keeps no file and sends no line anywhere. How the lines
get to the place where you search them is for you to choose, and anything that reads the logs of containers will do.
[`examples/fluentd`](examples/fluentd/README.md) has two [Fluentd](https://www.fluentd.org/) configurations
(and [`examples/fluent-bit`](examples/fluent-bit/README.md) the same two for [Fluent Bit](https://fluentbit.io/), checked the same way):

- **Kubernetes** (`kubernetes.conf`): Fluentd on each node reads the log files of the containers of the gate, takes only the
  standard output, drops the wrapper that the container runtime writes around each line, and writes the line as the gate wrote it.
- **Docker or Compose** (`docker.conf`): the `fluentd` log driver sends each line to Fluentd, which drops the wrapper of the driver.

Both end in a file, one JSON line each, which DuckDB reads (the next section). For another place (S3 for Athena, Elasticsearch,
CloudWatch Logs), change the `<match>` block: the plugin changes, the filters do not.

Two things that a collector gets wrong, and that the configurations and their check are there for:

- **The line has a `time` of its own.** A JSON parser takes the field that it is told is the time out of the record, and the gate's
  `time` would be gone (`keep_time_key true`).
- **Only the standard output is audit.** What the gate says on the standard error is its own log. A JSON log line on stderr is
  not an audit line, and must not become one.

A collector that delivers at least once can repeat a line: a line is told apart by `request_id` and `index` (and `part` for an
`overflow` line). Keep them.

`check.sh` of that directory (run in CI) feeds Fluentd with lines that the code of the gate wrote (a mutation, a refusal, a request with
no identity, and a launch whose long config is cut, with its `overflow` lines) and compares what comes out with what went in,
field for field. **Tried:** log files in the format of the runtime, which the script writes, and the real image of the gate with the
Docker log driver. **Not tried:** a node of a real cluster, and any output but a file.

## Find who did what

The lines are flat JSON, so DuckDB or Athena can read them as they are. With DuckDB (`audit.jsonl` is the
stdout of the gate, or what your collector wrote):

```sql
-- Who did anything to a run, and how did it end?
SELECT time, email, operation, outcome
FROM read_json_auto('audit.jsonl', format = 'newline_delimited')
WHERE event_type = 'mutation' AND list_contains(targets, 'run:fbf28b0c-b62a-4079-8cae-11a8cac53075')
ORDER BY time;

-- Who started which job?
SELECT time, email, [t for t in targets if starts_with(t, 'job:')] AS job, outcome
FROM read_json_auto('audit.jsonl', format = 'newline_delimited')
WHERE event_type = 'mutation' AND category = 'launch'
ORDER BY time;

-- What was refused, and why?
SELECT reason, count(*) AS requests
FROM read_json_auto('audit.jsonl', format = 'newline_delimited')
WHERE event_type = 'unauthenticated'
GROUP BY reason ORDER BY requests DESC;

-- The whole value that a line had to cut (a run config, for example), from its overflow lines
SELECT request_id, field, string_agg(chunk, '' ORDER BY part) AS json_text
FROM read_json_auto('audit.jsonl', format = 'newline_delimited')
WHERE event_type = 'overflow' AND part > 0
GROUP BY request_id, field;
```

Because a run config is stored by Dagster itself, a run that was launched and later deleted is still
joined to its launch by `run:<id>`, and its config is in the record.

## What it covers, and what it does not

- **Covered:** every mutation, and the REST posts that report asset events, that go through the gate.
- **Not covered:** what does not go through the webserver. The daemon (schedules and sensors that start
  runs), the `dagster` CLI, and `kubectl exec` or `kubectl port-forward` to the webserver's port bypass the gate,
  so they leave no line. Control who can do those with Kubernetes RBAC, and use the Kubernetes audit log.
- **Secrets:** a run config and an error message are recorded whole, as Dagster itself stores and shows them.
  Do not write a password in a run config (use Dagster's `EnvVar`). The lines hold email addresses: decide who
  can read them and how long they are kept.
- **A page on another site:** the webserver runs a mutation sent by `GET`, and one sent by a `POST` of `text/plain` (tried on 1.13.31). A page on another site can make a browser send those with no preflight, with the cookies of the login in front of the gate. In `enforce` the gate refuses them (405 and 415, a line each) and takes only `application/json` and `application/graphql`, which a browser must ask about first. It compares the whole type: Dagster takes `text/plain; x=application/json` for JSON, and a browser takes it for `text/plain`. `audit-only` refuses nothing. The REST posts (`/report_asset_*`) are not covered: a client of those may send no type at all. Another defense, a check of `Origin` or `Sec-Fetch-Site`, is not built.
- **The gate is in the path:** when it is down, the UI is down.
- **A WebSocket** is checked when it is opened, not again while it lives.
- **Roles are only as good as the table.** Where Dagster+ says nothing the role is a guess (see "Roles"), and the groups come from the token: whoever can change them at the identity provider can change the roles.

The reasoning, the threats and the open questions are in [`docs/threat-model.md`](docs/threat-model.md)
and [`docs/design.md`](docs/design.md). The plan is in [`docs/stories.md`](docs/stories.md).

## What is tried and what is not

- **Tried:** against `dagster-webserver` 1.13.31 with a small job: launching a run through the gate puts the
  run id in the line, the same id that the client got; a refused request is a line with no name; stdout holds
  only JSON lines; with roles set, a viewer could not launch, a launcher could, a launcher could not reload the
  workspace and an editor could. The tests (about 1,500) include hostile input, and most rules were checked by breaking them
  on purpose and seeing a test fail.
- **Not tried:** a real identity provider (a mock one signs the tokens in the tests); other Dagster versions; a cluster that is not kind (the Kubernetes example runs on kind and its network plugin, kindnet; **EKS has not been tried**);
  a heavy load; the published image on `arm64` (it is built for it, and CI starts the `amd64` one); the role table against a real Dagster+ (the roles that it does not state).
- **Not built yet:** limits and timeouts for large requests.

## Roadmap

- [x] Read a request the way Dagster reads it (checked against Dagster's own code)
- [x] Name the mutations in it, behind an alias or a fragment too
- [x] One audit line for each mutation, with what it acted on and the config of a launch, and nothing lost to a cut
- [x] How it ended, and the id of the run that a launch made
- [x] The user from a JWT, and a request with no verified identity is refused
- [x] The user from an AWS ALB token (`alb`; tried once on a real ALB with Cognito, by email only)
- [x] **Role-based access control**: refuse a request when the role of the user is not enough, with a rehearsal in `audit-only` ([#34](https://github.com/HirofumiTsuda/dagster-access-gate/issues/34))
- [x] A Dockerfile, built and started in CI ([#9](https://github.com/HirofumiTsuda/dagster-access-gate/issues/9))
- [x] An example for Docker Compose, with a real Dagster, run in CI ([`examples/compose`](examples/compose/README.md))
- [x] A published image: GHCR, `amd64` and `arm64`, signed, from a tag (`docker-publish.yml`, with a dry run that publishes nothing)
- [x] The image is scanned with Trivy before a tag and every week (`image-scan.yml`)
- [x] How to collect the lines: Fluentd and Fluent Bit configurations for Kubernetes and for the Docker log driver, checked against the real lines ([`examples/fluentd`](examples/fluentd/README.md), [`examples/fluent-bit`](examples/fluent-bit/README.md))
- [x] An example for Kubernetes with the official Dagster chart, in two forms (in front of the Service, or in the pod of the webserver), with Fluentd on the nodes, run on kind in CI every week ([`examples/helm`](examples/helm/README.md))
- [ ] Cognito tried with a real user pool ([#53](https://github.com/HirofumiTsuda/dagster-access-gate/issues/53))
- [ ] An example for Amazon ECS ([#55](https://github.com/HirofumiTsuda/dagster-access-gate/issues/55))
- [ ] Limits and timeouts for large requests
- [x] Tests on the oldest supported and on the newest Dagster, every week (`dagster-watch.yml`), with a hash of Dagster's request reader kept for each version

## Develop

```bash
uv sync --group dagster --group dev     # the tests run Dagster's own request reader, so they need the dagster group
uv run pytest
uv run ruff check . && uv run ruff format --check . && uv run mypy src tests
```

Every test has a time limit of 20 seconds (`pytest-timeout`, set in `pyproject.toml`), so a test that waits for
something that never comes fails instead of hanging the run. The slowest honest test takes about half a second.

## License

MIT
