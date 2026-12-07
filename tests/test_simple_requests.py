"""A mutation that a browser can send without asking first (S11, #12).

A page on another site can make a browser send a `GET`, or a `POST` of `text/plain`, `application/x-www-form-urlencoded` or
`multipart/form-data` (or none), with the cookies of the login in front of the gate, and with no preflight. Dagster runs a
mutation sent that way. A request of `application/json` or `application/graphql` needs a preflight, which the page cannot pass.
So in `enforce` a mutation must come in one of those two, unless the setting says that it may not.
"""

import json
from typing import Any
from urllib.parse import quote

import httpx
import pytest
from audit_helpers import KILL, ListAuditLog
from authn_helpers import FixedAuthenticator
from fake_upstream import unused_url
from oracle import Executed, dagster_reads

from dagster_access_gate.identity import Identity
from dagster_access_gate.mutations import Role
from dagster_access_gate.policy import Policy
from dagster_access_gate.proxy import create_app
from dagster_access_gate.record import EventType, Mode
from dagster_access_gate.roles import RoleMap

USER = Identity("user-1", "u@example.com")
MUTATION = f"mutation {{ {KILL} }}"
READ = "{ version }"
THROUGH = 502  # nobody listens upstream: the gate tried to reach it
NOT_ALLOWED, UNSUPPORTED, FORBIDDEN = 405, 415, 403


def gate(
    audit: ListAuditLog,
    *,
    role: Role = Role.ADMIN,
    mode: Mode = Mode.ENFORCE,
    allow: bool = False,
) -> httpx.AsyncClient:
    app = create_app(
        unused_url(),
        audit=audit,
        authenticator=FixedAuthenticator(USER),
        policy=Policy(
            mode=mode,
            roles=RoleMap(users={USER.subject: role}),
            allow_simple_mutations=allow,
        ),
    )
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gate"
    )


def post(
    query: str, content_type: str | None, *, in_url: bool = False
) -> dict[str, Any]:
    headers = {"Content-Type": content_type} if content_type else {}
    if in_url:
        return {
            "method": "POST",
            "url": "/graphql?query=" + quote(query),
            "headers": headers,
            "content": b"",
        }
    return {
        "method": "POST",
        "url": "/graphql",
        "headers": headers,
        "content": json.dumps({"query": query}).encode(),
    }


def get(query: str) -> dict[str, Any]:
    return {
        "method": "GET",
        "url": "/graphql?query=" + quote(query),
        "headers": {},
        "content": b"",
    }


async def status_of(client: httpx.AsyncClient, request: dict[str, Any]) -> int:
    response = await client.request(**request)
    return response.status_code


# ---- what passes


@pytest.mark.parametrize(
    "content_type",
    [
        "application/json",
        "application/json; charset=utf-8",
        " application/json ;charset=utf-8",
        "application/graphql",
    ],
)
async def test_a_mutation_in_a_type_that_needs_a_preflight_goes_through(
    content_type: str,
) -> None:
    request = post(MUTATION, content_type)
    if content_type == "application/graphql":
        request["content"] = MUTATION.encode()
    async with gate(ListAuditLog()) as client:
        assert await status_of(client, request) == THROUGH


@pytest.mark.parametrize(
    "request_",
    [get(READ), post(READ, "text/plain", in_url=True), post(READ, None, in_url=True)],
    ids=["get", "text_plain", "no_type"],
)
async def test_a_read_goes_through_in_any_way(request_: dict[str, Any]) -> None:
    async with gate(ListAuditLog(), role=Role.VIEWER) as client:
        assert await status_of(client, request_) == THROUGH


# ---- what is refused

SIMPLE = {
    "get": (get(MUTATION), NOT_ALLOWED),
    "text_plain_in_url": (post(MUTATION, "text/plain", in_url=True), UNSUPPORTED),
    "form": (
        post(MUTATION, "application/x-www-form-urlencoded", in_url=True),
        UNSUPPORTED,
    ),
    "multipart": (
        post(MUTATION, "multipart/form-data; boundary=x", in_url=True),
        UNSUPPORTED,
    ),
    "no_type": (post(MUTATION, None, in_url=True), UNSUPPORTED),
    # Dagster takes this for JSON (it looks for the words in the header), and a browser takes it for text/plain.
    "json_in_a_parameter": (
        post(MUTATION, "text/plain; x=application/json"),
        UNSUPPORTED,
    ),
    "json_after_text": (post(MUTATION, "text/plain, application/json"), UNSUPPORTED),
    "json_then_text": (post(MUTATION, "application/json, text/plain"), UNSUPPORTED),
    "json_as_a_prefix": (post(MUTATION, "application/jsonp"), UNSUPPORTED),
}


@pytest.mark.parametrize("name", SIMPLE)
async def test_a_mutation_a_browser_can_send_with_no_preflight_is_refused(
    name: str,
) -> None:
    request, status = SIMPLE[name]
    audit = ListAuditLog()
    async with gate(audit) as client:
        assert await status_of(client, request) == status


async def test_dagster_does_run_a_mutation_in_a_type_that_only_mentions_json() -> None:
    # The reason that the type is compared exactly and not searched for the way Dagster does.
    request = post(MUTATION, "text/plain; x=application/json")
    case = {
        "method": "POST",
        "target": "/graphql",
        "headers": request["headers"],
        "body": request["content"].decode(),
    }

    dagster = await dagster_reads(case)

    assert isinstance(dagster, Executed)


async def test_a_mutation_is_refused_for_the_way_it_was_sent_before_the_role_is_asked() -> (
    None
):
    audit = ListAuditLog()
    async with gate(audit, role=Role.VIEWER) as client:
        status = await status_of(client, get(MUTATION))

    assert status == NOT_ALLOWED
    [line] = audit.events
    assert line.reason == "simple_request"


async def test_the_refusal_is_a_line_for_each_mutation_that_names_the_user() -> None:
    audit = ListAuditLog()
    query = f"mutation {{ a: {KILL} b: {KILL} }}"
    async with gate(audit) as client:
        await client.get("/graphql", params={"query": query})

    assert [l.event_type for l in audit.events] == [EventType.REFUSED] * 2
    line = audit.events[0]
    assert (
        line.sub,
        line.email,
        line.http_status,
        line.reason,
        line.allowed,
        line.outcome,
        line.mode,
        line.method,
    ) == (
        "user-1",
        "u@example.com",
        405,
        "simple_request",
        False,
        None,
        Mode.ENFORCE,
        "GET",
    )


async def test_the_answer_of_a_refusal_says_which_method_is_allowed() -> None:
    async with gate(ListAuditLog()) as client:
        response = await client.get("/graphql", params={"query": MUTATION})

    assert response.headers["Allow"] == "POST"


# ---- what is not touched


async def test_audit_only_refuses_nothing() -> None:
    audit = ListAuditLog()
    async with gate(audit, mode=Mode.AUDIT_ONLY) as client:
        assert await status_of(client, get(MUTATION)) == THROUGH
    assert all(e.event_type is not EventType.REFUSED for e in audit.events)


async def test_the_setting_lets_them_through_and_the_role_still_counts() -> None:
    audit = ListAuditLog()
    async with gate(audit, allow=True) as client:
        assert await status_of(client, get(MUTATION)) == THROUGH
    async with gate(audit, allow=True, role=Role.VIEWER) as client:
        assert await status_of(client, get(MUTATION)) == FORBIDDEN


async def test_a_query_and_a_mutation_in_one_request_count_as_a_mutation() -> None:
    audit = ListAuditLog()
    async with gate(audit) as client:
        assert (
            await status_of(
                client, get(f"query q {{ version }} mutation m {{ {KILL} }}")
            )
            == NOT_ALLOWED
        )
