"""Every field of the line of each kind of refusal, so that the way the lines are built can change and these cannot."""

import json
from typing import Any

import httpx
import pytest
from audit_helpers import ListAuditLog
from authn_helpers import FixedAuthenticator
from fake_upstream import unused_url
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from dagster_access_gate.identity import Identity, Rejected, Rejection
from dagster_access_gate.mutations import Role
from dagster_access_gate.policy import Policy
from dagster_access_gate.proxy import create_app
from dagster_access_gate.record import Mode
from dagster_access_gate.roles import RoleMap

USER = Identity("user-1", "u@example.com")
NOBODY = Identity("n", None)
LAUNCH = json.dumps(
    {"query": "mutation { launchRun(executionParams: {}) { __typename } }"}
)
JSON = {"Content-Type": "application/json"}
HTTP_PEER = "203.0.113.9"
WEBSOCKET_PEER = "testclient"


def gate(
    who: Identity | Rejected, mode: Mode, roles: RoleMap
) -> tuple[Any, ListAuditLog]:
    audit = ListAuditLog()
    app = create_app(
        unused_url(),
        audit=audit,
        authenticator=FixedAuthenticator(who),
        policy=Policy(mode=mode, roles=roles),
    )
    return app, audit


def written(audit: ListAuditLog) -> list[dict[str, Any]]:
    """Each line, with what it has (nothing that is null or empty), and without the time and the id."""
    lines = []
    for event in audit.events:
        line = json.loads(event.to_line())
        line.pop("time")
        line.pop("request_id")
        lines.append({k: v for k, v in line.items() if v not in (None, [])})
    return lines


async def put(app: Any, method: str, path: str, body: str = "") -> httpx.Response:
    transport = httpx.ASGITransport(app=app, client=(HTTP_PEER, 4321))
    async with httpx.AsyncClient(transport=transport, base_url="http://gate") as c:
        return await c.request(
            method, path, content=body or None, headers=JSON if body else None
        )


VIEWER_ONLY = RoleMap(users={USER.subject: Role.VIEWER})
SOMEBODY_ELSE = RoleMap(users={"x": Role.ADMIN})


async def test_no_token_is_a_401_and_a_line_with_no_name() -> None:
    app, audit = gate(Rejected(Rejection.NO_TOKEN), Mode.ENFORCE, VIEWER_ONLY)

    response = await put(app, "POST", "/graphql", LAUNCH)

    assert (
        response.status_code,
        response.text,
        response.headers.get("www-authenticate"),
    ) == (401, "Unauthorized", "Bearer")
    assert written(audit) == [
        {
            "event_type": "unauthenticated",
            "http_status": 401,
            "method": "POST",
            "mode": "enforce",
            "path": "/graphql",
            "peer_ip": HTTP_PEER,
            "reason": "no_token",
            "schema_version": 1,
        }
    ]


async def test_keys_that_cannot_be_had_are_a_503_and_say_so_in_the_line() -> None:
    app, audit = gate(
        Rejected(Rejection.KEYS_UNAVAILABLE), Mode.AUDIT_ONLY, VIEWER_ONLY
    )

    response = await put(app, "POST", "/graphql", LAUNCH)

    assert (
        response.status_code,
        response.text,
        response.headers.get("www-authenticate"),
    ) == (503, "Service Unavailable", None)
    assert written(audit) == [
        {
            "event_type": "unauthenticated",
            "http_status": 503,
            "method": "POST",
            "mode": "audit-only",
            "path": "/graphql",
            "peer_ip": HTTP_PEER,
            "reason": "keys_unavailable",
            "schema_version": 1,
        }
    ]


async def test_a_mutation_that_the_role_does_not_allow_is_a_403_and_its_own_refused_line() -> (
    None
):
    app, audit = gate(USER, Mode.ENFORCE, VIEWER_ONLY)

    response = await put(app, "POST", "/graphql", LAUNCH)

    assert (response.status_code, response.text) == (403, "Forbidden")
    assert written(audit) == [
        {
            "allowed": False,
            "category": "launch",
            "email": "u@example.com",
            "event_type": "refused",
            "http_status": 403,
            "index": 0,
            "method": "POST",
            "mode": "enforce",
            "operation": "launchRun",
            "path": "/graphql",
            "peer_ip": HTTP_PEER,
            "required_role": "LAUNCHER",
            "role": "VIEWER",
            "schema_version": 1,
            "sub": "user-1",
        }
    ]


async def test_a_read_with_no_role_is_a_403_and_a_line_of_its_own() -> None:
    app, audit = gate(NOBODY, Mode.ENFORCE, SOMEBODY_ELSE)

    response = await put(app, "GET", "/")

    assert (response.status_code, response.text) == (403, "Forbidden")
    assert written(audit) == [
        {
            "allowed": False,
            "event_type": "refused",
            "http_status": 403,
            "method": "GET",
            "mode": "enforce",
            "path": "/",
            "peer_ip": HTTP_PEER,
            "required_role": "VIEWER",
            "schema_version": 1,
            "sub": "n",
        }
    ]


def refused_websocket(who: Identity | Rejected) -> tuple[ListAuditLog, int]:
    app, audit = gate(who, Mode.ENFORCE, SOMEBODY_ELSE)
    with (
        TestClient(app) as client,
        pytest.raises(WebSocketDisconnect) as closed,
        client.websocket_connect("/graphql", subprotocols=["graphql-ws"]),
    ):
        pass
    return audit, closed.value.code


def test_a_websocket_with_no_token_is_closed_and_a_line_with_no_name() -> None:
    audit, code = refused_websocket(Rejected(Rejection.NO_TOKEN))

    assert code == 1008
    assert written(audit) == [
        {
            "event_type": "unauthenticated",
            "method": "WEBSOCKET",
            "mode": "enforce",
            "path": "/graphql",
            "peer_ip": WEBSOCKET_PEER,
            "reason": "no_token",
            "schema_version": 1,
        }
    ]


def test_a_websocket_with_no_role_is_closed_and_a_refused_line() -> None:
    audit, code = refused_websocket(NOBODY)

    assert code == 1008
    assert written(audit) == [
        {
            "allowed": False,
            "event_type": "refused",
            "method": "WEBSOCKET",
            "mode": "enforce",
            "path": "/graphql",
            "peer_ip": WEBSOCKET_PEER,
            "required_role": "VIEWER",
            "schema_version": 1,
            "sub": "n",
        }
    ]
