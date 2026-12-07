"""Taking in the body of a request, within a size and a time.

The gate reads the whole body of a request, so that what it audits is what the webserver is sent. Without a limit,
a body with no end puts the gate out of memory, and one that is sent a byte at a time keeps a request open for as long as
the client likes. The limit is on the arrival of the body, never on the answer of the webserver (a launch can be slow).
"""

import asyncio

from starlette.requests import Request
from starlette.types import Message

from dagster_access_gate.reading import Reason


async def take_in(request: Request, limit: int, timeout: float) -> Request | Reason:
    """The request with its body read (and ready to be read again), or why it was refused: too large, or too slow."""
    declared = request.headers.get("content-length", "")
    # A length that says it is too large is believed without reading anything; one that is not a number is not
    # believed, and the body is counted as it comes.
    if declared.isascii() and declared.isdigit() and int(declared) > limit:
        return Reason.BODY_TOO_LARGE
    chunks: list[bytes] = []
    size = 0
    try:
        async with asyncio.timeout(timeout):
            async for chunk in request.stream():
                size += len(chunk)
                if size > limit:
                    return Reason.BODY_TOO_LARGE
                chunks.append(chunk)
    except TimeoutError:
        return Reason.BODY_TIMEOUT
    return Request(request.scope, _replay(b"".join(chunks)))


def _replay(body: bytes):  # type: ignore[no-untyped-def]
    sent = False

    async def receive() -> Message:
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    return receive
