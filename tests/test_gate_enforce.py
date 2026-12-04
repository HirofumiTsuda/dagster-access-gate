import json
from collections.abc import Iterator

import httpx
import pytest
from audit_helpers import KILL, ListAuditLog
from authn_helpers import FixedAuthenticator
from fake_upstream import serve, unused_url
from starlette.applications import Starlette
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from dagster_access_gate.identity import Identity, Rejected, Rejection
from dagster_access_gate.mutations import Role
from dagster_access_gate.policy import Policy
from dagster_access_gate.proxy import create_app
from dagster_access_gate.record import AuditEvent, EventType, Mode
from dagster_access_gate.roles import RoleMap

JSON = {"Content-Type": "application/json"}
LAUNCH = json.dumps(
    {"query": "mutation { launchRun(executionParams: {}) { __typename } }"}
)
KILL_REQUEST = json.dumps({"query": f"mutation {{ {KILL} }}"})
READ = json.dumps({"query": "{ version }"})
GRAPHQL_WS = ["graphql-ws"]
POLICY_VIOLATION = 1008
USER = Identity("test-user", "test@example.com")


@pytest.fixture(scope="module")
def upstream_url() -> Iterator[str]:
    with serve() as url:
        yield url


def gate_with(
    upstream: str,
    role: Role | None,
    mode: Mode,
    audit: ListAuditLog,
    *,
    configured: bool = True,
) -> Starlette:
    """A gate where the user has `role` (or none, while the map is configured for others)."""
    if not configured:
        roles = RoleMap()
    elif role is None:
        roles = RoleMap(users={"somebody-else": Role.ADMIN})
    else:
        roles = RoleMap(users={USER.subject: role})
    return create_app(
        upstream,
        audit=audit,
        authenticator=FixedAuthenticator(USER),
        policy=Policy(mode=mode, roles=roles),
    )


def client(app: Starlette) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gate"
    )


async def send(
    app: Starlette, method: str, path: str, body: str = ""
) -> httpx.Response:
    async with client(app) as c:
        return await c.request(
            method, path, content=body or None, headers=JSON if body else None
        )


def only(audit: ListAuditLog) -> AuditEvent:
    [event] = audit.events
    return event


# ---- enforce


async def test_a_viewer_cannot_launch_and_the_request_never_reaches_the_webserver() -> (
    None
):
    audit = ListAuditLog()
    app = gate_with(unused_url(), Role.VIEWER, Mode.ENFORCE, audit)

    response = await send(app, "POST", "/graphql", LAUNCH)

    assert (response.status_code, response.text) == (403, "Forbidden"), (
        "a 502 would mean that the gate asked the webserver"
    )
    e = only(audit)
    assert (e.event_type, e.operation, e.http_status) == (
        EventType.REFUSED,
        "launchRun",
        403,
    )
    assert (e.sub, e.role, e.required_role, e.allowed, e.mode) == (
        "test-user",
        "VIEWER",
        "LAUNCHER",
        False,
        Mode.ENFORCE,
    )
    assert e.outcome is None, "it did not run, so there is no outcome to say"


async def test_the_answer_of_a_refusal_does_not_say_which_role_was_needed() -> None:
    response = await send(
        gate_with(unused_url(), Role.VIEWER, Mode.ENFORCE, ListAuditLog()),
        "POST",
        "/graphql",
        LAUNCH,
    )

    assert "LAUNCHER" not in response.text and "role" not in response.text.lower()
    assert "www-authenticate" not in response.headers, (
        "a 403 is not a request to log in again"
    )


async def test_a_launcher_can_launch_and_the_line_says_so(upstream_url: str) -> None:
    audit = ListAuditLog()

    response = await send(
        gate_with(upstream_url, Role.LAUNCHER, Mode.ENFORCE, audit),
        "POST",
        "/graphql",
        LAUNCH,
    )

    assert response.status_code == 200
    e = only(audit)
    assert (e.event_type, e.role, e.required_role, e.allowed) == (
        EventType.MUTATION,
        "LAUNCHER",
        "LAUNCHER",
        True,
    )


async def test_a_read_only_query_needs_only_a_role(upstream_url: str) -> None:
    audit = ListAuditLog()

    response = await send(
        gate_with(upstream_url, Role.VIEWER, Mode.ENFORCE, audit),
        "POST",
        "/graphql",
        READ,
    )

    assert response.status_code == 200
    assert audit.events == []


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("GET", "/", ""),
        ("GET", "/server_info", ""),
        ("POST", "/graphql", READ),
        ("POST", "/graphql", LAUNCH),
    ],
)
async def test_a_user_with_no_role_is_refused_for_everything_but_health(
    method: str, path: str, body: str
) -> None:
    audit = ListAuditLog()

    response = await send(
        gate_with(unused_url(), None, Mode.ENFORCE, audit), method, path, body
    )

    assert response.status_code == 403
    e = only(audit)
    assert (e.event_type, e.role, e.allowed, e.http_status) == (
        EventType.REFUSED,
        None,
        False,
        403,
    )


async def test_health_needs_no_role() -> None:
    response = await send(
        gate_with(unused_url(), None, Mode.ENFORCE, ListAuditLog()), "GET", "/health"
    )

    assert response.status_code == 200


async def test_a_request_with_several_mutations_is_refused_whole_and_names_only_the_one_that_is_not_allowed() -> (
    None
):
    audit = ListAuditLog()
    body = json.dumps(
        {
            "query": f'mutation {{ a: {KILL} b: startSchedule(scheduleSelector: {{repositoryLocationName: "l", repositoryName: "r", scheduleName: "s"}}) {{ __typename }} }}'
        }
    )

    response = await send(
        gate_with(unused_url(), Role.LAUNCHER, Mode.ENFORCE, audit),
        "POST",
        "/graphql",
        body,
    )

    assert response.status_code == 403, (
        "the first is allowed, the second is not, and nothing goes on"
    )
    e = only(audit)
    assert (e.operation, e.alias, e.index, e.required_role) == (
        "startSchedule",
        "b",
        1,
        "EDITOR",
    )


async def test_every_mutation_that_is_not_allowed_has_its_own_line() -> None:
    audit = ListAuditLog()
    body = json.dumps(
        {
            "query": f'mutation {{ {KILL} reloadWorkspace {{ __typename }} startSensor(sensorSelector: {{repositoryLocationName: "l", repositoryName: "r", sensorName: "s"}}) {{ __typename }} }}'
        }
    )

    await send(
        gate_with(unused_url(), Role.VIEWER, Mode.ENFORCE, audit),
        "POST",
        "/graphql",
        body,
    )

    assert [e.operation for e in audit.events] == [
        "terminateRun",
        "reloadWorkspace",
        "startSensor",
    ]
    assert {e.event_type for e in audit.events} == {EventType.REFUSED}


async def test_a_rest_post_needs_editor(upstream_url: str) -> None:
    audit = ListAuditLog()
    path = "/report_asset_materialization/a/b"

    refused = await send(
        gate_with(unused_url(), Role.LAUNCHER, Mode.ENFORCE, audit), "POST", path, "{}"
    )
    allowed = await send(
        gate_with(upstream_url, Role.EDITOR, Mode.ENFORCE, audit), "POST", path, "{}"
    )

    assert (refused.status_code, allowed.status_code) == (403, 200)
    first, second = audit.events
    assert (first.event_type, first.required_role) == (EventType.REFUSED, "EDITOR")
    assert (second.event_type, second.allowed) == (EventType.REST_POST, True)


async def test_a_mutation_that_the_table_does_not_know_needs_admin(
    upstream_url: str,
) -> None:
    body = json.dumps({"query": "mutation { aBrandNewMutation { __typename } }"})

    refused = await send(
        gate_with(unused_url(), Role.EDITOR, Mode.ENFORCE, ListAuditLog()),
        "POST",
        "/graphql",
        body,
    )
    allowed = await send(
        gate_with(upstream_url, Role.ADMIN, Mode.ENFORCE, ListAuditLog()),
        "POST",
        "/graphql",
        body,
    )

    assert (refused.status_code, allowed.status_code) == (403, 200)


@pytest.mark.parametrize("role", list(Role))
async def test_a_request_that_cannot_be_read_is_refused_for_every_role(
    role: Role,
) -> None:
    audit = ListAuditLog()

    response = await send(
        gate_with(unused_url(), role, Mode.ENFORCE, audit),
        "POST",
        "/graphql",
        '{"query": "mutation {"}',
    )

    assert response.status_code == 403
    e = only(audit)
    assert (e.event_type, e.reason, e.required_role, e.allowed) == (
        EventType.REFUSED,
        "syntax_error",
        None,
        False,
    )


async def test_a_graphiql_page_view_is_a_page_and_needs_a_role_only(
    upstream_url: str,
) -> None:
    async with client(
        gate_with(upstream_url, Role.VIEWER, Mode.ENFORCE, ListAuditLog())
    ) as c:
        response = await c.get("/graphql", headers={"Accept": "text/html"})

    assert response.status_code == 200


async def test_the_identity_is_still_checked_first() -> None:
    audit = ListAuditLog()
    app = create_app(
        unused_url(),
        audit=audit,
        authenticator=FixedAuthenticator(Rejected(Rejection.NO_TOKEN)),
        policy=Policy(mode=Mode.ENFORCE, roles=RoleMap(default=Role.ADMIN)),
    )

    response = await send(app, "POST", "/graphql", LAUNCH)

    assert response.status_code == 401
    assert only(audit).event_type is EventType.UNAUTHENTICATED


# ---- the websocket


def test_a_websocket_with_a_role_is_passed_on(upstream_url: str) -> None:
    audit = ListAuditLog()
    with (
        TestClient(gate_with(upstream_url, Role.VIEWER, Mode.ENFORCE, audit)) as c,
        c.websocket_connect("/graphql", subprotocols=GRAPHQL_WS) as ws,
    ):
        ws.send_text("hello")
        assert ws.receive_text() == "echo:hello"

    assert audit.events == []


def test_a_websocket_with_no_role_is_closed_before_the_webserver_and_recorded() -> None:
    audit = ListAuditLog()
    with (
        TestClient(gate_with(unused_url(), None, Mode.ENFORCE, audit)) as c,
        pytest.raises(WebSocketDisconnect) as closed,
        c.websocket_connect("/graphql", subprotocols=GRAPHQL_WS),
    ):
        pass

    assert closed.value.code == POLICY_VIOLATION
    e = only(audit)
    assert (e.event_type, e.method, e.role, e.required_role, e.allowed) == (
        EventType.REFUSED,
        "WEBSOCKET",
        None,
        "VIEWER",
        False,
    )


def test_a_websocket_is_not_refused_in_audit_only_mode_even_with_no_role(
    upstream_url: str,
) -> None:
    with (
        TestClient(gate_with(upstream_url, None, Mode.AUDIT_ONLY, ListAuditLog())) as c,
        c.websocket_connect("/graphql", subprotocols=GRAPHQL_WS) as ws,
    ):
        ws.send_text("hi")
        assert ws.receive_text() == "echo:hi"


# ---- audit-only: the rehearsal


async def test_in_audit_only_a_viewer_launching_goes_through_and_the_line_says_it_would_be_refused(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()

    response = await send(
        gate_with(upstream_url, Role.VIEWER, Mode.AUDIT_ONLY, audit),
        "POST",
        "/graphql",
        LAUNCH,
    )

    assert response.status_code == 200, "audit-only never refuses by role"
    e = only(audit)
    assert (e.event_type, e.role, e.required_role, e.allowed, e.http_status) == (
        EventType.MUTATION,
        "VIEWER",
        "LAUNCHER",
        False,
        200,
    )


async def test_in_audit_only_a_launcher_launching_is_marked_allowed(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()

    await send(
        gate_with(upstream_url, Role.LAUNCHER, Mode.AUDIT_ONLY, audit),
        "POST",
        "/graphql",
        LAUNCH,
    )

    e = only(audit)
    assert (e.role, e.required_role, e.allowed) == ("LAUNCHER", "LAUNCHER", True)


async def test_in_audit_only_a_user_with_no_role_goes_through_and_is_marked_as_one_who_would_be_refused(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()

    response = await send(
        gate_with(upstream_url, None, Mode.AUDIT_ONLY, audit),
        "POST",
        "/graphql",
        KILL_REQUEST,
    )

    assert response.status_code == 200
    e = only(audit)
    assert (e.role, e.required_role, e.allowed) == (None, "LAUNCHER", False)


async def test_in_audit_only_with_no_roles_configured_the_role_fields_are_empty(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()

    await send(
        gate_with(upstream_url, None, Mode.AUDIT_ONLY, audit, configured=False),
        "POST",
        "/graphql",
        LAUNCH,
    )

    e = only(audit)
    assert (e.role, e.required_role, e.allowed) == (None, None, None)


async def test_in_audit_only_a_request_that_cannot_be_read_is_marked_as_one_that_would_be_refused(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()

    await send(
        gate_with(upstream_url, Role.ADMIN, Mode.AUDIT_ONLY, audit),
        "POST",
        "/graphql",
        '{"query": "mutation {"}',
    )

    e = only(audit)
    assert (e.event_type, e.role, e.required_role, e.allowed) == (
        EventType.UNREADABLE,
        "ADMIN",
        None,
        False,
    )


async def test_the_mode_is_on_the_line() -> None:
    audit = ListAuditLog()

    await send(
        gate_with(unused_url(), Role.ADMIN, Mode.AUDIT_ONLY, audit),
        "POST",
        "/graphql",
        LAUNCH,
    )

    assert only(audit).mode is Mode.AUDIT_ONLY


async def test_the_written_line_has_the_new_fields() -> None:
    audit = ListAuditLog()
    await send(
        gate_with(unused_url(), Role.VIEWER, Mode.ENFORCE, audit),
        "POST",
        "/graphql",
        LAUNCH,
    )

    line = json.loads(only(audit).to_line())

    assert (
        line["event_type"],
        line["role"],
        line["required_role"],
        line["allowed"],
        line["mode"],
    ) == (
        "refused",
        "VIEWER",
        "LAUNCHER",
        False,
        "enforce",
    )
