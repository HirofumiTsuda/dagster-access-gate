import asyncio
import contextlib
from collections.abc import MutableMapping
from http import HTTPMethod, HTTPStatus
from typing import Any, Final

import httpx
import websockets
from starlette.applications import Starlette
from starlette.background import BackgroundTask
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response, StreamingResponse
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocket, WebSocketDisconnect

HEALTH_PATH: Final = "/health"
ANYTHING: Final = "/{path:path}"

ACCEPT_ENCODING: Final = b"accept-encoding"
CONNECTION: Final = b"connection"
CONTENT_LENGTH: Final = b"content-length"
HOST: Final = b"host"
IDENTITY: Final = b"identity"
HOP_BY_HOP: Final = frozenset(
    {
        CONNECTION,
        b"keep-alive",
        b"proxy-authenticate",
        b"proxy-authorization",
        b"te",
        b"trailer",
        b"transfer-encoding",
        b"upgrade",
    }
)

CONNECT_TIMEOUT_SECONDS: Final = 5.0
WEBSOCKET_FAILURE_CODE: Final = 1011
WEBSOCKET_POLICY_CODE: Final = 1008


def build_client(upstream: str) -> httpx.AsyncClient:
    # trust_env=False: HTTP_PROXY and friends would send traffic meant for the
    # loopback to a proxy. No read timeout yet: a launch can be slow, and the
    # limits are still to be decided (docs/stories.md, D6).
    return httpx.AsyncClient(
        base_url=upstream,
        timeout=httpx.Timeout(None, connect=CONNECT_TIMEOUT_SECONDS),
        follow_redirects=False,
        trust_env=False,
    )


def create_app(upstream: str, client: httpx.AsyncClient | None = None) -> Starlette:
    client = client or build_client(upstream)
    websocket_upstream = "ws" + upstream.removeprefix("http")

    async def health(request: Request) -> Response:
        return PlainTextResponse("ok")

    async def forward(request: Request) -> Response:
        return await _forward_http(client, request)

    async def forward_websocket(websocket: WebSocket) -> None:
        await _forward_websocket(websocket_upstream, websocket)

    return Starlette(
        routes=[
            Route(HEALTH_PATH, health, methods=[HTTPMethod.GET]),
            Route(ANYTHING, forward, methods=list(HTTPMethod)),
            WebSocketRoute(ANYTHING, forward_websocket),
        ]
    )


def _hop_by_hop(headers: list[tuple[bytes, bytes]]) -> frozenset[bytes]:
    named = {
        token.strip().lower().encode("latin-1")
        for name, value in headers
        if name.lower() == CONNECTION
        for token in value.decode("latin-1").split(",")
    }
    return HOP_BY_HOP | named


def _upstream_headers(request: Request) -> list[tuple[bytes, bytes]]:
    raw = request.headers.raw
    dropped = _hop_by_hop(raw) | {HOST, CONTENT_LENGTH, ACCEPT_ENCODING}
    return [(k, v) for k, v in raw if k.lower() not in dropped] + [
        (ACCEPT_ENCODING, IDENTITY)
    ]


def _raw_path(scope: MutableMapping[str, Any]) -> bytes:
    return scope.get("raw_path") or scope["path"].encode()


def _is_ascii_target(scope: MutableMapping[str, Any]) -> bool:
    # A target with bytes outside ASCII is not a valid URL. httpx cannot send it as
    # it came, and a %XX rewrite would be read by the server as another string than
    # the one the gate read. Refusing it leaves no difference to exploit.
    return _raw_path(scope).isascii() and scope["query_string"].isascii()


def _target(request: Request) -> str:
    query = request.scope["query_string"]
    return _raw_path(request.scope).decode("ascii") + (
        ("?" + query.decode("ascii")) if query else ""
    )


async def _forward_http(client: httpx.AsyncClient, request: Request) -> Response:
    if not _is_ascii_target(request.scope):
        return PlainTextResponse("Bad Request", status_code=HTTPStatus.BAD_REQUEST)
    body = await request.body()
    outgoing = client.build_request(
        request.method,
        _target(request),
        headers=_upstream_headers(request),
        content=body or None,
    )
    try:
        upstream = await client.send(outgoing, stream=True)
    except httpx.TimeoutException:
        return PlainTextResponse(
            "Gateway Timeout", status_code=HTTPStatus.GATEWAY_TIMEOUT
        )
    except httpx.TransportError:
        return PlainTextResponse("Bad Gateway", status_code=HTTPStatus.BAD_GATEWAY)

    response = StreamingResponse(
        # aiter_raw, not aiter_bytes: a compressed answer must reach the client as it is,
        # together with its Content-Encoding header.
        upstream.aiter_raw(),
        status_code=upstream.status_code,
        background=BackgroundTask(upstream.aclose),
    )
    dropped = _hop_by_hop(upstream.headers.raw)
    # Set directly: a dict would keep one Set-Cookie of several.
    response.raw_headers = [
        (k.lower(), v) for k, v in upstream.headers.raw if k.lower() not in dropped
    ]
    return response


async def _forward_websocket(upstream_origin: str, websocket: WebSocket) -> None:
    if not _is_ascii_target(websocket.scope):
        await websocket.close(code=WEBSOCKET_POLICY_CODE)
        return
    query = websocket.scope["query_string"].decode("ascii")
    url = (
        upstream_origin
        + _raw_path(websocket.scope).decode("ascii")
        + (("?" + query) if query else "")
    )
    try:
        # proxy=None for the same reason as trust_env=False above.
        async with websockets.connect(
            url,
            subprotocols=websocket.scope.get("subprotocols") or None,
            proxy=None,
            compression=None,
        ) as upstream:
            await websocket.accept(subprotocol=upstream.subprotocol)
            await _relay(websocket, upstream)
    except (OSError, websockets.InvalidHandshake, websockets.InvalidURI):
        await websocket.close(code=WEBSOCKET_FAILURE_CODE)


async def _relay(websocket: WebSocket, upstream: websockets.ClientConnection) -> None:
    async def to_upstream() -> None:
        while True:
            message = await websocket.receive()
            if message["type"] == "websocket.disconnect":
                return
            await upstream.send(
                message["text"] if message.get("text") is not None else message["bytes"]
            )

    async def to_client() -> None:
        async for message in upstream:
            if isinstance(message, str):
                await websocket.send_text(message)
            else:
                await websocket.send_bytes(message)

    tasks = [asyncio.create_task(to_upstream()), asyncio.create_task(to_client())]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    with contextlib.suppress(RuntimeError, WebSocketDisconnect):
        await websocket.close(code=upstream.close_code or 1000)
    await upstream.close()
