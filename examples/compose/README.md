# Try the gate with Docker Compose

A Dagster webserver with one job, the gate in front of it, and a mock identity provider that gives you tokens.
It runs the way the gate runs in a pod: the gate and the webserver are two containers in **one network
namespace** (`network_mode: "service:gate"`). The webserver listens on `127.0.0.1:3000` there, so **nothing
but the gate can reach it**. Only the gate publishes a port (8080).

```bash
cd examples/compose
docker compose up --build --wait
```

The first run builds three images and takes a few minutes (Dagster is the slow one).

## Look at what each role can do

The mock identity provider gives a token to anybody, for a user in the group of the same name:
`/token/viewer`, `/token/launcher`, `/token/editor`, `/token/admin`, and `/token/nobody` (a group with no role).
The gate maps `viewers`, `launchers`, `editors` and `admins` to the roles VIEWER, LAUNCHER, EDITOR and ADMIN.

```bash
GATE=http://127.0.0.1:8080
token() { curl -s http://127.0.0.1:9000/token/$1; }
gql() { curl -s -H "Authorization: Bearer $(token $1)" -H 'Content-Type: application/json' \
          -d "{\"query\": \"$2\"}" $GATE/graphql; echo; }

gql viewer   '{ version }'                     # {"data":{"version":"1.13.31"}}
gql viewer   'mutation { reloadWorkspace { __typename } }'    # Forbidden: a viewer cannot reload
gql launcher 'mutation { reloadWorkspace { __typename } }'    # Forbidden: a launcher cannot either
gql editor   'mutation { reloadWorkspace { __typename } }'    # {"data":{"reloadWorkspace":...}}
curl -s -o /dev/null -w '%{http_code}\n' $GATE/graphql        # 401: no token, no entry
```

The UI is at <http://127.0.0.1:8080>, but a browser does not send a token, so the gate answers 401. Put a login that
sends a signed token in front of the gate (see the main README), or use `curl` as above.

## Read the audit lines

Each mutation is one JSON line on the standard output of the gate:

```bash
docker compose logs --no-log-prefix gate | grep '^{'
```

A refusal by role is a line with `event_type` `refused`, the `role` of the user and the `required_role`; no `outcome`,
because it did not run. Search them with DuckDB as the main README shows.

## Rehearse before you refuse

Run the gate in `audit-only` first. Nothing is refused, and each line says `allowed: false` where `enforce` would
refuse, so you see who would be refused before you turn it on:

```bash
GATE_MODE=audit-only docker compose up --build --wait
```

## What is in it, and what is not

- `gate`: the image of this repository, read-only, with no capabilities, as user 10001. Its settings are the
  environment variables in `docker-compose.yml`.
- `webserver`: Dagster 1.13.31 (the version that the gate was tried against) with one job. Telemetry is off. Its
  dependencies, and those of `idp`, are installed with `uv sync --locked` from the `uv.lock` next to each Dockerfile,
  so every version is fixed, not only the two that are named.
- `idp`: **a mock. It gives a token to anybody.** In a real deployment the tokens come from your login (Google IAP,
  Cloudflare Access, oauth2-proxy and the like) and the gate holds the public keys of that issuer.
- The mock identity provider and the gate share the public key through a volume. A real issuer would be a JWKS URL or a
  key file.

`check.sh` starts the example and checks what this page says (no published port but 8080, nothing answers on 3000 from
another container, what each role can do, and the audit lines). CI runs it.

```bash
docker compose down -v      # stop it, and drop the keys
```
