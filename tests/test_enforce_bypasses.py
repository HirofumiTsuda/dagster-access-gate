"""Whatever way a mutation is sent, a user whose role is too low never reaches the webserver.

The requests are those of the S1 corpus, the ones that Dagster executes and the ones that it does
not, and one request for each mutation of the table in each of the ways that Dagster reads a query.
The webserver is an address that nobody listens on: a 502 means that the gate tried to reach it, a
403 that it refused first.
"""

import json
from typing import Any
from urllib.parse import quote

import pytest
from audit_helpers import ListAuditLog
from authn_helpers import FixedAuthenticator
from fake_upstream import unused_url
from graphql import OperationType, parse
from graphql.language import OperationDefinitionNode
from oracle import Executed, dagster_reads, load_corpus

from dagster_access_gate.analysis import Analysis, analyze
from dagster_access_gate.identity import Identity
from dagster_access_gate.mutations import Role, table
from dagster_access_gate.policy import Policy
from dagster_access_gate.proxy import create_app
from dagster_access_gate.record import Mode
from dagster_access_gate.roles import RoleMap

CORPUS = load_corpus()
USER = Identity("user-1", "u@example.com")
FORBIDDEN = 403
BAD_GATEWAY = 502


def gate(role: Role, audit: ListAuditLog | None = None) -> Any:
    return create_app(
        unused_url(),
        audit=audit or ListAuditLog(),
        authenticator=FixedAuthenticator(USER),
        # The way a mutation is sent is refused on its own (test_simple_requests.py); these tests are about the role, whatever the way.
        policy=Policy(
            mode=Mode.ENFORCE,
            roles=RoleMap(users={USER.subject: role}),
            allow_simple_mutations=True,
        ),
    )


async def status_of(app: Any, case: dict[str, Any]) -> int:
    """The status of the answer, with the request put to the gate as an ASGI message, byte for byte."""
    path, _, query = case["target"].partition("?")
    body = (
        bytes.fromhex(case["body_hex"]) if "body_hex" in case else case["body"].encode()
    )
    scope = {
        "type": "http",
        "http_version": "1.1",
        "method": case["method"],
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": query.encode(),
        "root_path": "",
        "headers": [
            (k.lower().encode(), v.encode()) for k, v in case["headers"].items()
        ],
        "client": ("203.0.113.9", 4321),
        "server": ("gate", 80),
    }
    sent = False
    status: list[int] = []

    async def receive() -> dict[str, Any]:
        nonlocal sent
        if sent:
            return {"type": "http.disconnect"}
        sent = True
        return {"type": "http.request", "body": body, "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.start":
            status.append(message["status"])

    await app(scope, receive, send)
    return status[0]


def mutates(query: object, operation_name: object) -> bool:
    """Whether the operation that Dagster would run is a mutation, by graphql-core alone."""
    if not isinstance(query, str):
        return False
    try:
        document = parse(query)
    except Exception:  # noqa: BLE001 - Dagster rejects what does not parse
        return False
    operations = [
        d for d in document.definitions if isinstance(d, OperationDefinitionNode)
    ]
    if isinstance(operation_name, str):
        operations = [
            o for o in operations if o.name and o.name.value == operation_name
        ]
    return len(operations) == 1 and operations[0].operation is OperationType.MUTATION


def needed(query: str, operation_name: object) -> Role:
    analysis = analyze(
        query, operation_name if isinstance(operation_name, str) else None
    )
    assert isinstance(analysis, Analysis)
    entries = table()
    return max(
        (
            entries[f.name].role if f.name in entries else Role.ADMIN
            for f in analysis.mutations
        ),
        default=Role.VIEWER,
    )


def names(cases: list[dict[str, Any]]) -> list[str]:
    return [c["name"] for c in cases]


@pytest.mark.parametrize("case", CORPUS, ids=names(CORPUS))
async def test_a_viewer_never_gets_a_mutation_to_the_webserver(
    case: dict[str, Any],
) -> None:
    dagster = await dagster_reads(case)

    status = await status_of(gate(Role.VIEWER), case)

    if isinstance(dagster, Executed) and mutates(dagster.query, dagster.operation_name):
        assert status == FORBIDDEN, "Dagster would run a mutation for a viewer"


@pytest.mark.parametrize("case", CORPUS, ids=names(CORPUS))
@pytest.mark.parametrize("role", list(Role))
async def test_a_request_that_the_gate_cannot_read_is_refused_for_every_role(
    case: dict[str, Any], role: Role
) -> None:
    if "unreadable_reason" not in case or case["unreadable_reason"] == "graphiql_page":
        pytest.skip("the gate reads it, or it is a page")

    assert await status_of(gate(role), case) == FORBIDDEN


@pytest.mark.parametrize("case", CORPUS, ids=names(CORPUS))
async def test_a_role_one_step_below_is_refused_and_the_role_needed_is_let_through(
    case: dict[str, Any],
) -> None:
    dagster = await dagster_reads(case)
    if not (
        isinstance(dagster, Executed)
        and isinstance(dagster.query, str)
        and mutates(dagster.query, dagster.operation_name)
        and "unreadable_reason" not in case
    ):
        pytest.skip("not a mutation that the gate reads")
    required = needed(dagster.query, dagster.operation_name)

    below = [r for r in Role if r < required]
    if below:
        assert await status_of(gate(max(below)), case) == FORBIDDEN
    assert await status_of(gate(required), case) == BAD_GATEWAY, (
        "with the role that is needed the gate tries the webserver"
    )


def ways(query: str) -> dict[str, dict[str, Any]]:
    """The same query, sent in each of the ways that Dagster reads one."""
    return {
        "json": {
            "method": "POST",
            "target": "/graphql",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"query": query}),
        },
        "get": {
            "method": "GET",
            "target": "/graphql?query=" + quote(query),
            "headers": {},
            "body": "",
        },
        "text_plain_url": {
            "method": "POST",
            "target": "/graphql?query=" + quote(query),
            "headers": {"Content-Type": "text/plain"},
            "body": "",
        },
        "graphql_body": {
            "method": "POST",
            "target": "/graphql",
            "headers": {"Content-Type": "application/graphql"},
            "body": query,
        },
    }


WAYS = list(ways("{ version }"))


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("name", sorted(table()))
async def test_each_mutation_of_the_table_in_each_way_is_refused_one_step_below_and_tried_at_its_role(
    name: str, way: str
) -> None:
    required = table()[name].role
    case = {
        "name": f"{name}-{way}",
        **ways(f"mutation {{ {name} {{ __typename }} }}")[way],
    }

    below = [r for r in Role if r < required]
    if below:
        assert await status_of(gate(max(below)), case) == FORBIDDEN, f"{name} by {way}"
    assert await status_of(gate(required), case) == BAD_GATEWAY, f"{name} by {way}"
    assert await status_of(gate(Role.ADMIN), case) == BAD_GATEWAY
