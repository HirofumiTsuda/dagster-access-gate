"""The size of a request body, and the time that it takes to arrive.

The gate reads the whole body of a request (to find the mutations in it), so a body that has no end, or one that is sent
a byte a minute, is a way to put the gate out of memory or out of work. A request over a limit is refused with a line,
in `audit-only` too: the limit protects the gate, not the record.
"""

import asyncio
import json
from collections.abc import AsyncIterator

import httpx
import pytest
from audit_helpers import ListAuditLog
from authn_helpers import FixedAuthenticator

from dagster_access_gate.identity import Rejected, Rejection
from dagster_access_gate.policy import Policy
from dagster_access_gate.proxy import create_app
from dagster_access_gate.record import EventType, Mode

LIMIT = 1000
TIMEOUT = 0.3


def answer() -> httpx.Response:
    # A stream, as the answer of a real server is: the gate passes it on as it comes.
    return httpx.Response(200, stream=httpx.ByteStream(b'{"data": {}}'))


class Upstream:
    """A webserver that keeps what it was sent."""

    def __init__(self) -> None:
        self.bodies: list[bytes] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.bodies.append(request.content)
        return answer()

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            transport=httpx.MockTransport(self.handler), base_url="http://webserver"
        )


def gate(
    upstream: Upstream,
    audit: ListAuditLog,
    *,
    mode: Mode = Mode.AUDIT_ONLY,
    authenticator: FixedAuthenticator | None = None,
) -> httpx.AsyncClient:
    app = create_app(
        "http://webserver",
        upstream.client(),
        audit,
        authenticator=authenticator or FixedAuthenticator(),
        policy=Policy(mode=mode, max_request_body=LIMIT, body_timeout=TIMEOUT),
    )
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gate"
    )


def query(size: int) -> bytes:
    """A GraphQL request whose body is exactly `size` bytes."""
    head = b'{"query": "query { version }", "pad": "'
    tail = b'"}'
    return head + b"x" * (size - len(head) - len(tail)) + tail


JSON = {"Content-Type": "application/json"}


async def test_a_body_at_the_limit_is_passed_on_unchanged() -> None:
    upstream, audit = Upstream(), ListAuditLog()
    body = query(LIMIT)
    async with gate(upstream, audit) as client:
        response = await client.post("/graphql", content=body, headers=JSON)

    assert response.status_code == 200
    assert upstream.bodies == [body]


@pytest.mark.parametrize("mode", [Mode.AUDIT_ONLY, Mode.ENFORCE])
async def test_a_body_over_the_limit_is_a_413_and_never_reaches_the_webserver(
    mode: Mode,
) -> None:
    upstream, audit = Upstream(), ListAuditLog()
    async with gate(upstream, audit, mode=mode) as client:
        response = await client.post("/graphql", content=query(LIMIT + 1), headers=JSON)

    assert response.status_code == 413
    assert upstream.bodies == []


async def test_the_refusal_is_a_line_that_names_the_user_and_says_why() -> None:
    upstream, audit = Upstream(), ListAuditLog()
    async with gate(upstream, audit) as client:
        await client.post("/graphql", content=query(LIMIT + 1), headers=JSON)

    [line] = audit.events
    assert (
        line.event_type,
        line.reason,
        line.http_status,
        line.sub,
        line.email,
        line.mode,
        line.outcome,
    ) == (
        EventType.UNREADABLE,
        "body_too_large",
        413,
        "test-user",
        "test@example.com",
        Mode.AUDIT_ONLY,
        None,
    )


async def test_a_body_that_says_it_is_too_large_is_refused_before_it_is_read() -> None:
    upstream, audit = Upstream(), ListAuditLog()
    read = 0

    async def body() -> AsyncIterator[bytes]:
        nonlocal read
        read += 1
        yield b"{}"

    async with gate(upstream, audit) as client:
        response = await client.post(
            "/graphql",
            content=body(),
            headers={**JSON, "Content-Length": str(LIMIT * 100)},
        )

    assert response.status_code == 413
    assert read == 0, "the body was read although its length was declared"


async def test_a_body_with_no_length_is_counted_as_it_comes_and_cut_off() -> None:
    upstream, audit = Upstream(), ListAuditLog()
    sent = 0

    async def body() -> AsyncIterator[bytes]:
        nonlocal sent
        for _ in range(10_000):
            sent += 100
            yield b"x" * 100

    async with gate(upstream, audit) as client:
        response = await client.post("/graphql", content=body(), headers=JSON)

    assert response.status_code == 413
    assert sent <= LIMIT + 200, f"{sent} bytes were taken after the limit was passed"
    assert upstream.bodies == []


@pytest.mark.parametrize("declared", ["abc", "-5", "", "1e9"])
async def test_a_length_that_is_not_a_number_does_not_stop_the_count(
    declared: str,
) -> None:
    upstream, audit = Upstream(), ListAuditLog()
    async with gate(upstream, audit) as client:
        response = await client.post(
            "/graphql",
            content=query(LIMIT + 1),
            headers={**JSON, "Content-Length": declared},
        )

    assert response.status_code in (400, 413)
    assert upstream.bodies == []


async def test_a_body_that_is_too_slow_is_a_408_and_a_line() -> None:
    upstream, audit = Upstream(), ListAuditLog()

    async def slow() -> AsyncIterator[bytes]:
        yield b'{"query": '
        await asyncio.sleep(TIMEOUT * 5)
        yield b'"query { version }"}'

    async with gate(upstream, audit) as client:
        response = await client.post("/graphql", content=slow(), headers=JSON)

    assert response.status_code == 408
    assert upstream.bodies == []
    [line] = audit.events
    assert (line.event_type, line.reason, line.http_status) == (
        EventType.UNREADABLE,
        "body_timeout",
        408,
    )


async def test_the_time_is_for_the_arrival_of_the_body_not_for_the_answer() -> None:
    audit = ListAuditLog()

    async def slow_answer(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(TIMEOUT * 3)
        return answer()

    upstream = Upstream()
    upstream.client = lambda: httpx.AsyncClient(  # type: ignore[method-assign]
        transport=httpx.MockTransport(slow_answer), base_url="http://webserver"
    )
    async with gate(upstream, audit) as client:
        response = await client.post("/graphql", content=query(200), headers=JSON)

    assert response.status_code == 200, "a launch that takes long must not be cut"


async def test_a_request_with_no_identity_is_a_401_whatever_the_size_of_its_body() -> (
    None
):
    upstream, audit = Upstream(), ListAuditLog()
    auth = FixedAuthenticator(Rejected(Rejection.NO_TOKEN))
    async with gate(upstream, audit, authenticator=auth) as client:
        response = await client.post("/graphql", content=query(LIMIT + 1), headers=JSON)

    assert response.status_code == 401
    [line] = audit.events
    assert (line.event_type, line.sub) == (EventType.UNAUTHENTICATED, None)


async def test_a_request_with_no_body_is_not_touched_by_the_limits() -> None:
    upstream, audit = Upstream(), ListAuditLog()
    async with gate(upstream, audit) as client:
        response = await client.get("/graphql", params={"query": "{ version }"})

    assert response.status_code == 200


async def test_what_is_read_is_what_is_audited_a_mutation_under_the_limit_still_has_its_line() -> (
    None
):
    upstream, audit = Upstream(), ListAuditLog()
    body = json.dumps({"query": 'mutation { terminateRun(runId: "x") { __typename } }'})
    async with gate(upstream, audit) as client:
        response = await client.post("/graphql", content=body, headers=JSON)

    assert response.status_code == 200
    [line] = audit.events
    assert line.event_type is EventType.MUTATION
