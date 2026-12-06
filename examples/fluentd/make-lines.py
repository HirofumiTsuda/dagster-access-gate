"""Makes the lines that the gate really writes, with the code of the gate, for check.sh. Prints one JSON line each.

A mutation that ran, a mutation that `enforce` refused, a request with no identity, and a launch with a run config so
long that the line is cut and its overflow lines are written: the shapes that a collector has to carry whole.
"""

import asyncio
import json
import sys

import httpx
from starlette.datastructures import Headers

from dagster_access_gate.audit import StdoutAuditLog
from dagster_access_gate.identity import Identity, Rejected, Rejection
from dagster_access_gate.mutations import Role
from dagster_access_gate.policy import Policy
from dagster_access_gate.proxy import create_app
from dagster_access_gate.record import Mode
from dagster_access_gate.roles import RoleMap

LAUNCH = json.dumps(
    {"query": "mutation { launchRun(executionParams: {}) { __typename } }"}
)


class Authenticator:
    credential_headers = frozenset({"authorization"})

    async def identify(self, headers: Headers) -> Identity | Rejected:
        who = headers.get("x-test-user")
        if who is None:
            return Rejected(Rejection.NO_TOKEN)
        return Identity(
            who, f"{who}@example.com", ("launchers",) if who == "alice" else ()
        )


async def post(app: object, user: str | None, body: str) -> int:
    headers = {"Content-Type": "application/json"}
    if user:
        headers["X-Test-User"] = user
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=transport, base_url="http://gate") as client:
        return (
            await client.post("/graphql", content=body, headers=headers)
        ).status_code


async def main() -> None:
    roles = RoleMap(groups={"launchers": Role.LAUNCHER})
    # The webserver is a port that nobody listens on: a launch that is allowed is a 502, and the line is still written.
    app = create_app(
        "http://127.0.0.1:9",
        audit=StdoutAuditLog(),
        authenticator=Authenticator(),
        policy=Policy(mode=Mode.ENFORCE, roles=roles),
    )
    await post(app, "alice", LAUNCH)  # a mutation that is allowed
    await post(app, "bob", LAUNCH)  # refused: bob has no role
    await post(app, None, LAUNCH)  # no identity
    long_config = json.dumps(
        {
            "query": "mutation($c: RunConfigData) { launchRun(executionParams: {runConfigData: $c}) { __typename } }",
            "variables": {"c": {"ops": {"x": {"config": {"text": "y" * 30000}}}}},
        }
    )
    await post(app, "alice", long_config)  # a line that is cut, and its overflow lines


asyncio.run(main())
sys.stdout.flush()
