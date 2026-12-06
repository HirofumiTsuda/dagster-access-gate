# dagster-access-gate

**Know who did what in Dagster OSS, and (next) decide who may do what.**

Dagster OSS has no login and no record of who launched a run, who stopped it, or who turned a schedule on.
`dagster-access-gate` is a small proxy that you put in front of `dagster-webserver`, as a sidecar (next to it,
in the same pod or task). It does not change or patch Dagster.

| | What you get | State |
|---|---|---|
| **Audit log** | One JSON line for each mutation: who, what, on which job, run, schedule or asset, with what config, and how it ended, including the id of the run that a launch made. You can search it with DuckDB or Athena. | works |
| **Login with the identity provider you already have** | The user comes from a signed JWT that your login sends in a header (logins such as Google IAP, Cloudflare Access or oauth2-proxy do). The gate checks it against the public keys of the issuer. It has no user database and no passwords. A request with no verified identity is refused. | works with a mock issuer; **not yet tried with a real login**; the AWS ALB format is next |
| **Role-based access control** | Refuse a request when the role of the user is not enough, for example: everybody can look, launchers can launch and stop runs, editors can start and stop schedules and reload a code location. Each of the 41 mutations of Dagster 1.13.31 already has its category and the role it will need in a table, and a test fails when Dagster adds one that the table does not know. | works (`enforce`); tried against a real `dagster-webserver` 1.13.31 with a mock issuer; **the roles that Dagster+ does not state are not verified** |

**Status: early (0.1.0).** The audit log and the login work, and were tried against a real
`dagster-webserver` 1.13.31 with a mock identity provider. The image is published (`ghcr.io/hirofumitsuda/dagster-access-gate:0.1.0`,
signed); there is no GitHub release page and no package on PyPI yet. See
[What is tried and what is not](#what-is-tried-and-what-is-not).

## Contents

- [Motivation](#motivation)
- [How it works](#how-it-works)
- [What a line says](#what-a-line-says)
- [Run it](#run-it)
- [Find who did what](#find-who-did-what)
- [With Amazon Cognito](#with-amazon-cognito)
- [Roles](#roles)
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

```
browser -> [login: ALB, IAP, oauth2-proxy ...] -> [dagster-access-gate :8080] -> [dagster-webserver 127.0.0.1:3000]
                  puts a JWT in a header                      |
                                                              +-> JSON lines on stdout -> your collector -> your store
```

- The login in front of the gate (not the gate) signs in the user and sends a **JWT**. The gate checks its
  signature with the public keys of that login, and takes the user from it. It has no users, no passwords, and no sessions.
- A request with no verified identity gets **401**. `GET /health` is the one path that is open.
- The request is passed on to the webserver unchanged, except that the header with the token is not passed on.
- The gate reads each GraphQL request the way Dagster reads it, names the mutations in it (behind an alias or a
  fragment too), and writes a line after the answer is known. It reads the answer to find the id of the run that a launch made.
- A read-only query and a page of the UI leave no line.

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

It needs Python 3.13 and [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/HirofumiTsuda/dagster-access-gate.git && cd dagster-access-gate
uv sync

export DAGSTER_ACCESS_GATE_UPSTREAM=http://127.0.0.1:3000          # the webserver
export DAGSTER_ACCESS_GATE_JWT_KEY_FILE=/etc/gate/idp-public.pem   # or ..._JWKS_URL=https://idp.example.com/keys
export DAGSTER_ACCESS_GATE_JWT_ISSUERS=https://idp.example.com
export DAGSTER_ACCESS_GATE_JWT_AUDIENCES=dagster

uv run dagster-access-gate     # listens on 0.0.0.0:8080; the audit lines go to stdout
```

### Try it with Docker Compose

[`examples/compose`](examples/compose/README.md) runs a Dagster webserver, the gate in front of it and a mock identity
provider with one command, and shows what each role can do and the lines it writes.

### As an image

The image is on GHCR, for `linux/amd64` and `linux/arm64`, with the tags `0.1.0`, `0.1` and `latest`. In production, pin the
digest, not a tag.

```bash
docker run --rm --read-only --cap-drop ALL -p 8080:8080 \
  -v /etc/gate/idp-public.pem:/keys/idp-public.pem:ro \
  -e DAGSTER_ACCESS_GATE_UPSTREAM=http://webserver:3000 \
  -e DAGSTER_ACCESS_GATE_JWT_KEY_FILE=/keys/idp-public.pem \
  -e DAGSTER_ACCESS_GATE_JWT_ISSUERS=https://idp.example.com \
  -e DAGSTER_ACCESS_GATE_JWT_AUDIENCES=dagster \
  ghcr.io/hirofumitsuda/dagster-access-gate:0.1.0
```

To build it yourself, `docker build -t dagster-access-gate .` and use that name in the command above.

The image is signed by the workflow that built it (keyless, with [cosign](https://github.com/sigstore/cosign)). To check that
it is the one that this repository's workflow pushed for a tag:

```bash
cosign verify ghcr.io/hirofumitsuda/dagster-access-gate:0.1.0 \
  --certificate-identity-regexp '^https://github.com/HirofumiTsuda/dagster-access-gate/.github/workflows/docker-publish.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

The image is about 85 MB (Alpine, Python 3.13, no pip), runs as user 10001 with no shell, and writes nothing, so the file
system can be read-only. It has a health check (`GET /health`). The configuration is the environment variables below.
`scripts/check-image.sh IMAGE` is what CI runs: it starts the image read-only with no capabilities and checks `/health`, the
user, a refusal that is one JSON line on stdout, and that the gate will not start with no identity.

The gate **does not start** without a way to tell who a request is: the keys, at least one issuer, and at
least one audience. It also refuses an algorithm that is `none` or HMAC, a keys URL that is not https (the
loopback excepted), and a key file that is missing, is not a key, or holds a private key.

The webserver should listen on the loopback only (`dagster-webserver -h 127.0.0.1`), in the same pod or task,
so that the gate is the only way to it.

### Settings

| Variable | Default | |
|---|---|---|
| `DAGSTER_ACCESS_GATE_UPSTREAM` | (required) | the origin of the webserver |
| `DAGSTER_ACCESS_GATE_HOST`, `..._PORT` | `0.0.0.0`, `8080` | where the gate listens |
| `DAGSTER_ACCESS_GATE_JWT_JWKS_URL` or `..._KEY_FILE` | (one is required) | the public keys: a JWKS URL, or a JWKS or PEM file |
| `DAGSTER_ACCESS_GATE_JWT_ISSUERS`, `..._AUDIENCES` | (required) | accepted `iss` and `aud`, separated by commas; any of them will do |
| `DAGSTER_ACCESS_GATE_JWT_HEADER` | `Authorization` | the header with the token (a `Bearer ` prefix is taken off) |
| `DAGSTER_ACCESS_GATE_JWT_ALGORITHMS` | `ES256,RS256` | only ES/RS/PS algorithms are allowed |
| `DAGSTER_ACCESS_GATE_JWT_LEEWAY` | `30` | seconds of clock difference that are accepted |
| `DAGSTER_ACCESS_GATE_JWT_SUBJECT_CLAIM`, `..._EMAIL_CLAIM`, `..._GROUPS_CLAIM` | `sub`, `email`, (none) | the names of the claims |
| `DAGSTER_ACCESS_GATE_MODE` | `audit-only` | `enforce` refuses what the role does not allow; `audit-only` only records what it would refuse |
| `DAGSTER_ACCESS_GATE_ROLES_GROUPS`, `..._ROLES_USERS` | (none) | `name=ROLE,name=ROLE`: a role for a group, or for a user (the `sub`, or the email in any case) |
| `DAGSTER_ACCESS_GATE_DEFAULT_ROLE` | (none) | the role of everybody who is identified |
| `DAGSTER_ACCESS_GATE_RECORD_RUN_CONFIG` | `true` | record the run config of a launch |
| `DAGSTER_ACCESS_GATE_MAX_RUN_CONFIG` | `8192` | characters of it in the line (the rest goes to `overflow` lines) |
| `DAGSTER_ACCESS_GATE_MAX_RESPONSE` | `1048576` | the most of an answer that is read to find the run id |

### With Amazon Cognito

Use the **ID token** of a user pool with the `jwt` source. Something in front of the gate has to send it in a header
(a browser sends no token); a login proxy such as oauth2-proxy can be set to, which has not been tried here. Cognito on an ALB (`authenticate-cognito`) needs the `alb`
source, which is not built yet.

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

## Roles

The roles are those of Dagster+: VIEWER < LAUNCHER < EDITOR < ADMIN, and each includes the ones before it.
A user gets the **highest** role that applies: from a group in the claim `GROUPS_CLAIM`, from the user (the `sub`, or
the email), or from the default role. **A user with no role is refused for everything** but `GET /health`.

**Turn it on in two steps.** First run in `audit-only` (the default) with the roles set: nothing is refused, and each
line says `allowed: false` where `enforce` would refuse. Look at who would be refused, then set `MODE=enforce`.

```bash
export DAGSTER_ACCESS_GATE_JWT_GROUPS_CLAIM=groups
export DAGSTER_ACCESS_GATE_ROLES_GROUPS="viewers=VIEWER,ops=LAUNCHER,data-eng=EDITOR,admins=ADMIN"
# first: audit-only, and look at the lines with allowed=false; then:
export DAGSTER_ACCESS_GATE_MODE=enforce
```

In `enforce`, a refusal is a `403 Forbidden` that does not say why, and nothing reaches the webserver. A request with
several mutations is refused whole if one is not allowed. A request that cannot be read is refused for every role.
A WebSocket needs a role when it is opened. A mutation that the table does not know needs ADMIN. The gate **does not
start** in `enforce` if nobody could get a role, or if groups are mapped and `GROUPS_CLAIM` is not set.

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

## What it covers, and what it does not

- **Covered:** every mutation, and the REST posts that report asset events, that go through the gate.
- **Not covered:** what does not go through the webserver. The daemon (schedules and sensors that start
  runs), the `dagster` CLI, and `kubectl exec` or `kubectl port-forward` to the webserver's port bypass the gate,
  so they leave no line. Control who can do those with Kubernetes RBAC, and use the Kubernetes audit log.
- **Secrets:** a run config and an error message are recorded whole, as Dagster itself stores and shows them.
  Do not write a password in a run config (use Dagster's `EnvVar`). The lines hold email addresses: decide who
  can read them and how long they are kept.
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
- **Not tried:** a real identity provider (a mock one signs the tokens in the tests); other Dagster versions;
  a heavy load; the published image on `arm64` (it is built for it, and CI starts the `amd64` one); the Helm chart of Dagster; the role table against a real Dagster+ (the roles that it does not state).
- **Not built yet:** the `alb` source for AWS ALB tokens, the example for Kubernetes, limits and timeouts
  for large requests.

## Roadmap

- [x] Read a request the way Dagster reads it (checked against Dagster's own code)
- [x] Name the mutations in it, behind an alias or a fragment too
- [x] One audit line for each mutation, with what it acted on and the config of a launch, and nothing lost to a cut
- [x] How it ended, and the id of the run that a launch made
- [x] The user from a JWT, and a request with no verified identity is refused
- [ ] The user from an AWS ALB token
- [x] **Role-based access control**: refuse a request when the role of the user is not enough, with a rehearsal in `audit-only` ([#34](https://github.com/HirofumiTsuda/dagster-access-gate/issues/34))
- [x] A Dockerfile, built and started in CI ([#9](https://github.com/HirofumiTsuda/dagster-access-gate/issues/9))
- [x] An example for Docker Compose, with a real Dagster, run in CI ([`examples/compose`](examples/compose/README.md))
- [x] A published image: GHCR, `amd64` and `arm64`, signed, from a tag (`docker-publish.yml`, with a dry run that publishes nothing)
- [ ] An example for Kubernetes (the Helm chart of Dagster)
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
