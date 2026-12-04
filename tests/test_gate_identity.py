import json
from collections.abc import Iterator

import httpx
import pytest
from audit_helpers import KILL, ListAuditLog
from dagster_access_gate.authn import JwtAuthenticator
from fake_upstream import serve, unused_url
from mock_idp import AUDIENCE, ISSUER, MockIdp, claims
from starlette.applications import Starlette
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from dagster_access_gate.identity import JwtVerifier, StaticKeys, UrlKeys
from dagster_access_gate.proxy import create_app
from dagster_access_gate.record import EventType

MUTATION = json.dumps({"query": f"mutation {{ {KILL} }}"})
JSON = {"Content-Type": "application/json"}
GRAPHQL_WS = ["graphql-ws"]
POLICY_VIOLATION = 1008


@pytest.fixture(scope="module")
def upstream_url() -> Iterator[str]:
    with serve() as url:
        yield url


@pytest.fixture(scope="module")
def idp() -> MockIdp:
    return MockIdp()


def real_authenticator(idp: MockIdp) -> JwtAuthenticator:
    verifier = JwtVerifier(
        StaticKeys.from_jwks(idp.jwks()), issuers=[ISSUER], audiences=[AUDIENCE]
    )
    return JwtAuthenticator(verifier, "Authorization")


def app_for(upstream: str, idp: MockIdp, audit: ListAuditLog) -> Starlette:
    return create_app(upstream, audit=audit, authenticator=real_authenticator(idp))


def gate(app: Starlette) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gate"
    )


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def test_a_request_with_a_good_token_goes_through_and_the_line_names_the_user(
    upstream_url: str, idp: MockIdp
) -> None:
    audit = ListAuditLog()
    async with gate(app_for(upstream_url, idp, audit)) as client:
        response = await client.post(
            "/graphql", content=MUTATION, headers=JSON | bearer(idp.token())
        )

    assert response.status_code == 200
    [e] = audit.events
    assert (e.event_type, e.operation) == (EventType.MUTATION, "terminateRun")
    assert (e.sub, e.email) == ("user-1", "alice@example.com")


async def test_the_identity_is_in_the_line_of_a_rest_post_and_of_a_request_that_cannot_be_read(
    upstream_url: str, idp: MockIdp
) -> None:
    audit = ListAuditLog()
    async with gate(app_for(upstream_url, idp, audit)) as client:
        await client.post(
            "/report_asset_materialization/a/b",
            content="{}",
            headers=JSON | bearer(idp.token()),
        )
        await client.post(
            "/graphql",
            content='{"query": "mutation {"}',
            headers=JSON | bearer(idp.token()),
        )

    rest, unreadable = audit.events
    assert (rest.event_type, rest.sub) == (EventType.REST_POST, "user-1")
    assert (unreadable.event_type, unreadable.sub, unreadable.email) == (
        EventType.UNREADABLE,
        "user-1",
        "alice@example.com",
    )


async def test_a_read_only_query_from_a_known_user_is_passed_on_and_leaves_no_line(
    upstream_url: str, idp: MockIdp
) -> None:
    audit = ListAuditLog()
    async with gate(app_for(upstream_url, idp, audit)) as client:
        response = await client.post(
            "/graphql",
            content=json.dumps({"query": "{ version }"}),
            headers=JSON | bearer(idp.token()),
        )

    assert response.status_code == 200
    assert audit.events == []


async def test_the_header_that_carried_the_token_is_not_passed_to_the_webserver(
    upstream_url: str, idp: MockIdp
) -> None:
    audit = ListAuditLog()
    async with gate(app_for(upstream_url, idp, audit)) as client:
        response = await client.get(
            "/echo/x", headers=bearer(idp.token()) | {"X-Other": "kept"}
        )

    names = [k.lower() for k, _ in response.json()["headers"]]
    assert "authorization" not in names
    assert "x-other" in names


async def test_no_token_is_a_401_that_never_reaches_the_upstream_and_is_recorded_without_a_name(
    idp: MockIdp,
) -> None:
    audit = ListAuditLog()
    async with gate(app_for(unused_url(), idp, audit)) as client:
        response = await client.post("/graphql", content=MUTATION, headers=JSON)

    assert response.status_code == 401, (
        "a 502 would mean that the gate asked the upstream"
    )
    assert response.headers["www-authenticate"] == "Bearer"
    [e] = audit.events
    assert (e.event_type, e.reason, e.http_status) == (
        EventType.UNAUTHENTICATED,
        "no_token",
        401,
    )
    assert (e.sub, e.email, e.operation, e.targets) == (None, None, None, ())
    assert (e.method, e.path) == ("POST", "/graphql")


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/"),
        ("GET", "/server_info"),
        ("GET", "/runs"),
        ("POST", "/graphql"),
        ("GET", "/graphql"),
        ("POST", "/report_asset_check/a"),
        ("GET", "/_next/static/chunks/main.js"),
    ],
)
async def test_every_path_but_health_wants_an_identity(
    idp: MockIdp, method: str, path: str
) -> None:
    audit = ListAuditLog()
    async with gate(app_for(unused_url(), idp, audit)) as client:
        response = await client.request(method, path)

    assert response.status_code == 401
    assert [e.event_type for e in audit.events] == [EventType.UNAUTHENTICATED]


async def test_a_mutation_without_a_token_is_not_read_so_it_does_not_name_the_mutation(
    idp: MockIdp,
) -> None:
    audit = ListAuditLog()
    async with gate(app_for(unused_url(), idp, audit)) as client:
        await client.post("/graphql", content=MUTATION, headers=JSON)

    assert [e.event_type for e in audit.events] == [EventType.UNAUTHENTICATED]


async def test_health_is_answered_without_a_token_and_leaves_no_line(
    idp: MockIdp,
) -> None:
    audit = ListAuditLog()
    async with gate(app_for(unused_url(), idp, audit)) as client:
        response = await client.get("/health")

    assert response.status_code == 200
    assert audit.events == []


@pytest.mark.parametrize(
    ("make", "reason"),
    [
        (lambda i: i.token(signed_by="other"), "bad_signature"),
        (lambda i: i.token(claims(exp=1)), "expired"),
        (lambda i: i.unsigned_token(), "algorithm_not_allowed"),
        (lambda i: i.token(claims(aud="another-app")), "wrong_audience"),
        (lambda i: i.token(claims(iss="https://evil.example.com")), "wrong_issuer"),
        (lambda i: "not-a-token", "malformed"),
        (lambda i: i.token(kid="nobody"), "unknown_key"),
    ],
)
async def test_a_token_that_does_not_check_out_is_a_401_that_says_nothing_of_why(
    idp: MockIdp, make: object, reason: str
) -> None:
    audit = ListAuditLog()
    token = make(idp)  # type: ignore[operator]
    async with gate(app_for(unused_url(), idp, audit)) as client:
        response = await client.get("/runs", headers=bearer(token))

    assert (response.status_code, response.text) == (401, "Unauthorized")
    [e] = audit.events
    assert (e.reason, e.sub) == (reason, None)


async def test_the_token_itself_is_never_written_to_the_record(idp: MockIdp) -> None:
    audit = ListAuditLog()
    token = idp.token(signed_by="other")
    async with gate(app_for(unused_url(), idp, audit)) as client:
        await client.get("/runs", headers=bearer(token))

    assert token not in "".join(e.to_line() for e in audit.events)


async def test_a_token_in_the_url_or_in_a_cookie_is_not_an_identity(
    idp: MockIdp,
) -> None:
    audit = ListAuditLog()
    async with gate(app_for(unused_url(), idp, audit)) as client:
        by_url = await client.get(f"/runs?token={idp.token()}")
        by_cookie = await client.get(
            "/runs", headers={"Cookie": f"token={idp.token()}"}
        )

    assert (by_url.status_code, by_cookie.status_code) == (401, 401)


async def test_two_authorization_headers_are_a_401(
    upstream_url: str, idp: MockIdp
) -> None:
    audit = ListAuditLog()
    async with gate(app_for(upstream_url, idp, audit)) as client:
        response = await client.get(
            "/runs",
            headers=[
                ("Authorization", f"Bearer {idp.token()}"),
                ("Authorization", "Bearer other"),
            ],
        )

    assert response.status_code == 401
    assert audit.events[0].reason == "malformed"


async def test_keys_that_cannot_be_had_are_a_503_so_that_the_operator_sees_a_problem_and_not_a_login_failure(
    idp: MockIdp,
) -> None:
    audit = ListAuditLog()
    async with httpx.AsyncClient(timeout=2) as keys_client:
        source = UrlKeys(f"{unused_url()}/jwks.json", keys_client)
        verifier = JwtVerifier(source, issuers=[ISSUER], audiences=[AUDIENCE])
        app = create_app(
            unused_url(),
            audit=audit,
            authenticator=JwtAuthenticator(verifier, "Authorization"),
        )
        async with gate(app) as client:
            response = await client.get("/runs", headers=bearer(idp.token()))

    assert response.status_code == 503
    assert (audit.events[0].reason, audit.events[0].http_status) == (
        "keys_unavailable",
        503,
    )


def test_a_websocket_with_a_good_token_is_passed_on(
    upstream_url: str, idp: MockIdp
) -> None:
    audit = ListAuditLog()
    with (
        TestClient(app_for(upstream_url, idp, audit)) as client,
        client.websocket_connect(
            "/graphql", subprotocols=GRAPHQL_WS, headers=bearer(idp.token())
        ) as ws,
    ):
        ws.send_text("hello")
        assert ws.receive_text() == "echo:hello"

    assert audit.events == []


def test_a_websocket_without_a_token_is_closed_before_it_reaches_the_upstream_and_is_recorded(
    idp: MockIdp,
) -> None:
    audit = ListAuditLog()
    with (
        TestClient(app_for(unused_url(), idp, audit)) as client,
        pytest.raises(WebSocketDisconnect) as closed,
        client.websocket_connect("/graphql", subprotocols=GRAPHQL_WS),
    ):
        pass

    assert closed.value.code == POLICY_VIOLATION
    [e] = audit.events
    assert (e.event_type, e.reason, e.method, e.path) == (
        EventType.UNAUTHENTICATED,
        "no_token",
        "WEBSOCKET",
        "/graphql",
    )
    assert e.sub is None


def test_a_websocket_with_a_bad_token_is_closed_and_recorded(
    upstream_url: str, idp: MockIdp
) -> None:
    audit = ListAuditLog()
    with (
        TestClient(app_for(upstream_url, idp, audit)) as client,
        pytest.raises(WebSocketDisconnect),
        client.websocket_connect(
            "/graphql",
            subprotocols=GRAPHQL_WS,
            headers=bearer(idp.token(signed_by="other")),
        ),
    ):
        pass

    assert audit.events[0].reason == "bad_signature"
