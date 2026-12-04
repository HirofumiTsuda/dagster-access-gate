"""Forwarding of a WebSocket to the webserver: opened once the gate has let it in, and relayed both ways."""

import asyncio
import contextlib
from typing import Final

import websockets
from starlette.websockets import WebSocket, WebSocketDisconnect

from dagster_access_gate.target import is_ascii_target, raw_path

WEBSOCKET_FAILURE_CODE: Final = 1011
WEBSOCKET_POLICY_CODE: Final = 1008


async def forward(upstream_origin: str, websocket: WebSocket) -> None:
    if not is_ascii_target(websocket.scope):
        await websocket.close(code=WEBSOCKET_POLICY_CODE)
        return
    query = websocket.scope["query_string"].decode("ascii")
    url = (
        upstream_origin
        + raw_path(websocket.scope).decode("ascii")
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
