"""Forwarding of an HTTP request to the webserver, and of its answer back.

The answer is read (up to a limit) only when the audit has something to take from it; the rest is
streamed as it comes, and a compressed or large answer is passed on whole and unchanged.
"""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from http import HTTPStatus
from typing import Final

import httpx
from starlette.background import BackgroundTask
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response, StreamingResponse

from dagster_access_gate.events import ResponseBody, ResponseReason
from dagster_access_gate.target import is_ascii_target, raw_path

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


def _hop_by_hop(headers: list[tuple[bytes, bytes]]) -> frozenset[bytes]:
    named = {
        token.strip().lower().encode("latin-1")
        for name, value in headers
        if name.lower() == CONNECTION
        for token in value.decode("latin-1").split(",")
    }
    return HOP_BY_HOP | named


def _upstream_headers(
    request: Request, credentials: frozenset[str]
) -> list[tuple[bytes, bytes]]:
    raw = request.headers.raw
    # The credential for the gate is not for the webserver.
    dropped = (
        _hop_by_hop(raw)
        | {HOST, CONTENT_LENGTH, ACCEPT_ENCODING}
        | {name.encode("latin-1") for name in credentials}
    )
    return [(k, v) for k, v in raw if k.lower() not in dropped] + [
        (ACCEPT_ENCODING, IDENTITY)
    ]


def _target(request: Request) -> str:
    query = request.scope["query_string"]
    return raw_path(request.scope).decode("ascii") + (
        ("?" + query.decode("ascii")) if query else ""
    )


@dataclass
class _Buffered:
    body: bytes | None
    # What was taken from the answer and what is left of it, when it was not read whole.
    taken: list[bytes]
    rest: AsyncIterator[bytes] | None
    reason: ResponseReason | None


async def read_body(upstream: httpx.Response, limit: int) -> _Buffered:
    """Take the answer into memory, up to the limit; if it is more, or compressed, stop and say why.

    What was taken and the rest are both kept, so that the answer can still be passed
    on whole and unchanged.
    """
    iterator = upstream.aiter_raw().__aiter__()
    encoding = upstream.headers.get("content-encoding", "").strip().lower()
    if encoding not in ("", "identity"):
        # Not decoded: what a compressed answer holds is not read.
        return _Buffered(None, [], iterator, ResponseReason.COMPRESSED)
    declared = upstream.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > limit:
        return _Buffered(None, [], iterator, ResponseReason.TOO_LARGE)
    taken: list[bytes] = []
    total = 0
    async for chunk in iterator:
        taken.append(chunk)
        total += len(chunk)
        if total > limit:
            return _Buffered(None, taken, iterator, ResponseReason.TOO_LARGE)
    return _Buffered(b"".join(taken), [], None, None)


async def _chain(
    taken: list[bytes], rest: AsyncIterator[bytes] | None
) -> AsyncIterator[bytes]:
    for chunk in taken:
        yield chunk
    if rest is not None:
        async for chunk in rest:
            yield chunk


def _answer_headers(upstream: httpx.Response) -> list[tuple[bytes, bytes]]:
    dropped = _hop_by_hop(upstream.headers.raw)
    # A list, not a dict: a dict would keep one Set-Cookie of several.
    return [(k.lower(), v) for k, v in upstream.headers.raw if k.lower() not in dropped]


async def forward(
    client: httpx.AsyncClient,
    request: Request,
    read_limit: int | None,
    credentials: frozenset[str],
) -> tuple[Response, ResponseBody]:
    if not is_ascii_target(request.scope):
        status = HTTPStatus.BAD_REQUEST
        return PlainTextResponse("Bad Request", status_code=status), ResponseBody(
            status
        )
    body = await request.body()
    outgoing = client.build_request(
        request.method,
        _target(request),
        headers=_upstream_headers(request, credentials),
        content=body or None,
    )
    try:
        upstream = await client.send(outgoing, stream=True)
        buffered = (
            await read_body(upstream, read_limit) if read_limit is not None else None
        )
    except httpx.TimeoutException:
        return _gateway_error(HTTPStatus.GATEWAY_TIMEOUT, "Gateway Timeout")
    except httpx.TransportError:
        return _gateway_error(HTTPStatus.BAD_GATEWAY, "Bad Gateway")

    headers = _answer_headers(upstream)
    if buffered is not None and buffered.body is not None:
        await upstream.aclose()
        response: Response = Response(buffered.body, status_code=upstream.status_code)
        if not any(k == CONTENT_LENGTH for k, _ in headers):
            headers.append((CONTENT_LENGTH, str(len(buffered.body)).encode()))
        response.raw_headers = headers
        return response, ResponseBody(upstream.status_code, buffered.body)

    streamed = (
        # aiter_raw, not aiter_bytes: a compressed answer must reach the client as it is,
        # together with its Content-Encoding header.
        upstream.aiter_raw()
        if buffered is None
        else _chain(buffered.taken, buffered.rest)
    )
    response = StreamingResponse(
        streamed,
        status_code=upstream.status_code,
        background=BackgroundTask(upstream.aclose),
    )
    response.raw_headers = headers
    reason = buffered.reason if buffered is not None else None
    return response, ResponseBody(upstream.status_code, None, reason)


def _gateway_error(status: HTTPStatus, text: str) -> tuple[Response, ResponseBody]:
    return PlainTextResponse(text, status_code=status), ResponseBody(
        status, None, ResponseReason.NO_RESPONSE
    )
