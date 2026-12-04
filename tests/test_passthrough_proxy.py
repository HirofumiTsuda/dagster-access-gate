import asyncio
import gzip
from collections.abc import AsyncIterator, Iterator, MutableMapping
from http import HTTPStatus
from typing import Any

import httpx
import pytest
from authn_helpers import ALLOW_ALL
from fake_upstream import GZIPPED_BODY, serve, unused_url
from starlette.applications import Starlette
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from dagster_access_gate.proxy import create_app


@pytest.fixture(scope="module")
def upstream_url() -> Iterator[str]:
    with serve() as url:
        yield url


@pytest.fixture
async def gate(upstream_url: str) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(upstream_url, authenticator=ALLOW_ALL)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gate"
    ) as client:
        yield client


def seen_by_upstream(response: httpx.Response) -> dict:
    return response.json()


def header_values(seen: dict, name: str) -> list[str]:
    return [v for k, v in seen["headers"] if k.lower() == name]


async def test_a_post_reaches_the_upstream_with_its_body_unchanged(
    gate: httpx.AsyncClient,
) -> None:
    body = b'{"query": "mutation { x }"}\xff\x00 not even utf-8'

    response = await gate.post(
        "/echo/graphql", content=body, headers={"Content-Type": "text/plain"}
    )

    seen = seen_by_upstream(response)
    assert (seen["method"], seen["path"], bytes.fromhex(seen["body_hex"])) == (
        "POST",
        "/echo/graphql",
        body,
    )


async def test_the_query_string_reaches_the_upstream_byte_for_byte(
    gate: httpx.AsyncClient,
) -> None:
    raw = "query=%7B+version+%7D&query=b&x=%E3%81%82&flag"

    response = await gate.get("/echo/graphql?" + raw)

    assert seen_by_upstream(response)["query"] == raw


@pytest.mark.parametrize("method", ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"])
async def test_every_method_is_passed_on(gate: httpx.AsyncClient, method: str) -> None:
    response = await gate.request(method, "/echo/x")

    assert seen_by_upstream(response)["method"] == method


async def test_the_status_headers_and_body_come_back(gate: httpx.AsyncClient) -> None:
    response = await gate.get("/teapot")

    assert (response.status_code, response.text, response.headers["x-custom"]) == (
        418,
        "short and stout",
        "kept",
    )


async def test_repeated_headers_such_as_set_cookie_all_come_back(
    gate: httpx.AsyncClient,
) -> None:
    response = await gate.get("/teapot")

    assert response.headers.get_list("set-cookie") == ["a=1", "b=2"]


async def test_a_redirect_is_returned_not_followed(gate: httpx.AsyncClient) -> None:
    response = await gate.get("/redirect")

    assert (response.status_code, response.headers["location"]) == (302, "/elsewhere")


async def test_the_upstream_is_asked_for_an_uncompressed_answer(
    gate: httpx.AsyncClient,
) -> None:
    response = await gate.get("/echo/x", headers={"Accept-Encoding": "gzip, br"})

    assert header_values(seen_by_upstream(response), "accept-encoding") == ["identity"]


async def test_a_compressed_answer_is_passed_back_untouched(
    gate: httpx.AsyncClient,
) -> None:
    response = await gate.get("/gzipped", headers={"Accept-Encoding": "identity"})

    assert response.headers["content-encoding"] == "gzip"
    assert response.content == gzip.decompress(GZIPPED_BODY), (
        "the client decodes what the gate passed on"
    )
    assert response.num_bytes_downloaded == len(GZIPPED_BODY), (
        "the bytes on the wire are the upstream's"
    )


async def test_the_host_header_is_the_upstreams_and_hop_by_hop_headers_stop_at_the_gate(
    gate: httpx.AsyncClient, upstream_url: str
) -> None:
    response = await gate.get(
        "/echo/x",
        headers={
            "Connection": "keep-alive, X-Hop",
            "X-Hop": "1",
            "Keep-Alive": "5",
            "TE": "trailers",
        },
    )

    seen = seen_by_upstream(response)
    assert header_values(seen, "host") == [upstream_url.removeprefix("http://")]
    assert header_values(seen, "keep-alive") == [] and header_values(seen, "te") == []
    assert header_values(seen, "x-hop") == [], (
        "a header named by Connection is hop-by-hop too"
    )


async def test_other_headers_are_passed_on(gate: httpx.AsyncClient) -> None:
    response = await gate.get(
        "/echo/x",
        headers={"Cookie": "a=1", "X-Thing": "v", "Authorization": "Bearer t"},
    )

    seen = seen_by_upstream(response)
    assert header_values(seen, "cookie") == ["a=1"]
    assert header_values(seen, "x-thing") == ["v"]
    assert header_values(seen, "authorization") == [], (
        "the credential for the gate is not for the webserver"
    )


async def test_an_unreachable_upstream_is_a_502() -> None:
    app = create_app(unused_url(), authenticator=ALLOW_ALL)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gate"
    ) as gate:
        response = await gate.get("/echo/x")

    assert response.status_code == 502


async def test_health_answers_200_without_the_upstream() -> None:
    app = create_app(unused_url(), authenticator=ALLOW_ALL)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gate"
    ) as gate:
        response = await gate.get("/health")

    assert response.status_code == 200


GRAPHQL_WS = ["graphql-ws"]


def test_a_websocket_is_passed_on_with_its_subprotocol(upstream_url: str) -> None:
    with (
        TestClient(create_app(upstream_url, authenticator=ALLOW_ALL)) as client,
        client.websocket_connect("/graphql", subprotocols=GRAPHQL_WS) as ws,
    ):
        assert ws.accepted_subprotocol == "graphql-ws"
        ws.send_text("hello")
        assert ws.receive_text() == "echo:hello"
        ws.send_bytes(b"\x00\x01")
        assert ws.receive_bytes() == b"echo:\x00\x01"


def test_a_close_by_the_upstream_reaches_the_client(upstream_url: str) -> None:
    with (
        TestClient(create_app(upstream_url, authenticator=ALLOW_ALL)) as client,
        client.websocket_connect("/graphql", subprotocols=GRAPHQL_WS) as ws,
    ):
        ws.send_text("close")
        message = ws.receive()

    assert message["type"] == "websocket.close"


def test_the_close_code_of_the_upstream_reaches_the_client(upstream_url: str) -> None:
    # The fake upstream closes with 4001 when it is sent "close".
    with (
        TestClient(create_app(upstream_url, authenticator=ALLOW_ALL)) as client,
        client.websocket_connect("/graphql", subprotocols=GRAPHQL_WS) as ws,
    ):
        ws.send_text("close")
        message = ws.receive()

    assert message["code"] == 4001


def test_messages_come_back_in_the_order_they_were_sent(upstream_url: str) -> None:
    sent = [f"m{n}" for n in range(50)]
    with (
        TestClient(create_app(upstream_url, authenticator=ALLOW_ALL)) as client,
        client.websocket_connect("/graphql", subprotocols=GRAPHQL_WS) as ws,
    ):
        for text in sent:
            ws.send_text(text)
        received = [ws.receive_text() for _ in sent]

    assert received == [f"echo:{t}" for t in sent]


def test_a_websocket_to_an_unreachable_upstream_is_refused() -> None:
    with (
        TestClient(create_app(unused_url(), authenticator=ALLOW_ALL)) as client,
        pytest.raises(WebSocketDisconnect),
        client.websocket_connect("/graphql", subprotocols=GRAPHQL_WS),
    ):
        pass


async def test_the_path_reaches_the_upstream_as_it_was_written(
    gate: httpx.AsyncClient,
) -> None:
    response = await gate.get("/echo/a%2Fb%20c")

    assert seen_by_upstream(response)["raw_path"] == "/echo/a%2Fb%20c"


async def test_the_environment_proxy_settings_are_not_used(
    upstream_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HTTP_PROXY", unused_url())
    monkeypatch.setenv("http_proxy", unused_url())
    app = create_app(upstream_url, authenticator=ALLOW_ALL)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gate"
    ) as gate:
        response = await gate.get("/echo/x")

    assert response.status_code == 200, "the gate must talk to the upstream directly"


async def asgi_status(app: Starlette, raw_target: bytes, type_: str = "http") -> int:
    path, _, query = raw_target.partition(b"?")
    scope = {
        "type": type_,
        "method": "GET",
        "path": path.decode("latin-1"),
        "raw_path": path,
        "query_string": query,
        "headers": [],
    }
    sent: list[MutableMapping[str, Any]] = []

    requested = False

    async def receive() -> dict:
        nonlocal requested
        if not requested:
            requested = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await asyncio.Event().wait()  # no disconnect: the client stays
        raise AssertionError("unreachable")

    async def send(message: MutableMapping[str, Any]) -> None:
        sent.append(message)

    await app(scope, receive, send)
    return next(m["status"] for m in sent if m["type"] == "http.response.start")


@pytest.mark.parametrize(
    "target", [b"/echo/x?q=\xff", b"/echo/\xe3\x81\x82", b"/echo/x?q=\xe3\x81\x82"]
)
async def test_a_target_with_bytes_that_are_not_ascii_is_refused_and_not_passed_on(
    upstream_url: str, target: bytes
) -> None:
    # httpx cannot send such a target as it came, and a %XX rewrite would be read
    # by the server as a different string than the one the gate read.
    assert (
        await asgi_status(create_app(upstream_url, authenticator=ALLOW_ALL), target)
        == HTTPStatus.BAD_REQUEST
    )


async def test_a_websocket_to_a_target_that_is_not_ascii_is_refused(
    upstream_url: str,
) -> None:
    scope = {
        "type": "websocket",
        "path": "/graphql",
        "raw_path": b"/graphql",
        "query_string": b"q=\xff",
        "headers": [],
        "subprotocols": GRAPHQL_WS,
    }
    sent: list[MutableMapping[str, Any]] = []

    async def receive() -> MutableMapping[str, Any]:
        return {"type": "websocket.connect"}

    async def send(message: MutableMapping[str, Any]) -> None:
        sent.append(message)

    await create_app(upstream_url, authenticator=ALLOW_ALL)(scope, receive, send)

    assert [m["type"] for m in sent] == ["websocket.close"], (
        "the gate must not accept it"
    )
    assert sent[0]["code"] == 1008
