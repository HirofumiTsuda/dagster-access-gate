"""A small stand-in for the Dagster webserver, served on a real socket."""

import gzip
import json
import socket
import threading
import time
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager

import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import (
    PlainTextResponse,
    RedirectResponse,
    Response,
    StreamingResponse,
)
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocket

GRAPHQL_WS = "graphql-ws"
GZIPPED_BODY = gzip.compress(b"compressed by the upstream")


async def echo(request: Request) -> Response:
    seen = {
        "method": request.method,
        "path": request.scope["path"],
        "raw_path": request.scope["raw_path"].decode("latin-1"),
        "query": request.scope["query_string"].decode("latin-1"),
        "body_hex": (await request.body()).hex(),
        "headers": [
            [k.decode("latin-1"), v.decode("latin-1")] for k, v in request.headers.raw
        ],
    }
    return Response(json.dumps(seen), media_type="application/json")


async def teapot(request: Request) -> Response:
    response = PlainTextResponse(
        "short and stout", status_code=418, headers={"X-Custom": "kept"}
    )
    response.raw_headers.append((b"set-cookie", b"a=1"))
    response.raw_headers.append((b"set-cookie", b"b=2"))
    return response


async def redirect(request: Request) -> Response:
    return RedirectResponse("/elsewhere", status_code=302)


async def gzipped(request: Request) -> Response:
    return Response(
        GZIPPED_BODY, headers={"Content-Encoding": "gzip", "Content-Type": "text/plain"}
    )


def scripted(request: Request, default: dict) -> Response:
    """Answers as the test asks, by headers: a body, a status, gzip, padding, or text that is not JSON."""
    status = int(request.headers.get("x-fake-status", "200"))
    if "x-fake-raw" in request.headers:
        return PlainTextResponse(request.headers["x-fake-raw"], status_code=status)
    body = (
        json.loads(request.headers["x-fake-body"])
        if "x-fake-body" in request.headers
        else default
    )
    if "x-fake-pad" in request.headers:
        body = {**body, "pad": "x" * int(request.headers["x-fake-pad"])}
    payload = json.dumps(body).encode()
    if "x-fake-chunked" in request.headers:
        # No Content-Length: the size of the answer is known only when it ends.
        async def chunks() -> AsyncIterator[bytes]:
            for i in range(0, len(payload), 1000):
                yield payload[i : i + 1000]

        return StreamingResponse(
            chunks(), status_code=status, media_type="application/json"
        )
    if "x-fake-cookies" in request.headers:
        response = Response(payload, status_code=status, media_type="application/json")
        response.raw_headers.append((b"set-cookie", b"a=1"))
        response.raw_headers.append((b"set-cookie", b"b=2"))
        return response
    if "x-fake-gzip" in request.headers:
        return Response(
            gzip.compress(payload),
            status_code=status,
            headers={"Content-Encoding": "gzip", "Content-Type": "application/json"},
        )
    return Response(payload, status_code=status, media_type="application/json")


async def graphql_http(request: Request) -> Response:
    await request.body()
    return scripted(request, {"data": {"ok": True}})


async def report(request: Request) -> Response:
    await request.body()
    return scripted(request, {})


async def graphql_ws(websocket: WebSocket) -> None:
    await websocket.accept(subprotocol=GRAPHQL_WS)
    while True:
        message = await websocket.receive()
        if message["type"] == "websocket.disconnect":
            return
        if message.get("text") == "close":
            await websocket.close(code=4001)
            return
        if message.get("text") is not None:
            await websocket.send_text("echo:" + message["text"])
        else:
            await websocket.send_bytes(b"echo:" + message["bytes"])


app = Starlette(
    routes=[
        Route(
            "/echo/{rest:path}",
            echo,
            methods=["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"],
        ),
        Route("/teapot", teapot),
        Route("/redirect", redirect),
        Route("/gzipped", gzipped),
        Route("/graphql", graphql_http, methods=["GET", "POST"]),
        Route(
            "/report_asset_materialization/{asset_key:path}", report, methods=["POST"]
        ),
        WebSocketRoute("/graphql", graphql_ws),
    ]
)


@contextmanager
def serve() -> Iterator[str]:
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started:
        assert time.monotonic() < deadline, "the fake upstream did not start"
        time.sleep(0.01)
    port = server.servers[0].sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=10)


def unused_url() -> str:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return f"http://127.0.0.1:{s.getsockname()[1]}"
