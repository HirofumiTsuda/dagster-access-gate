import asyncio
import contextlib
import logging
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from http import HTTPMethod, HTTPStatus
from typing import Final

import httpx
import websockets
from starlette.applications import Starlette
from starlette.background import BackgroundTask
from starlette.requests import HTTPConnection, Request
from starlette.responses import PlainTextResponse, Response, StreamingResponse
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocket, WebSocketDisconnect

from dagster_access_gate.audit import AuditLog, StdoutAuditLog
from dagster_access_gate.authn import Authenticator
from dagster_access_gate.events import (
    Plan,
    ResponseBody,
    ResponseReason,
    complete_events,
    plan_events,
    refused_event,
    unauthenticated_event,
    unreadable_event,
)
from dagster_access_gate.identity import Identity, Rejected, Rejection
from dagster_access_gate.mutations import Role
from dagster_access_gate.proxy_limits import MAX_RESPONSE
from dagster_access_gate.reading import Reason
from dagster_access_gate.record import AuditEvent, EventType, Mode
from dagster_access_gate.roles import RoleMap, judge, stamp
from dagster_access_gate.target import is_ascii_target, raw_path

logger = logging.getLogger(__name__)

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


def create_app(
    upstream: str,
    client: httpx.AsyncClient | None = None,
    audit: AuditLog | None = None,
    record_run_config: bool = True,
    max_response: int = MAX_RESPONSE,
    *,
    authenticator: Authenticator,
    mode: Mode = Mode.AUDIT_ONLY,
    roles: RoleMap | None = None,
) -> Starlette:
    client = client or build_client(upstream)
    audit = audit or StdoutAuditLog()
    websocket_upstream = "ws" + upstream.removeprefix("http")
    roles = roles or RoleMap()
    enforcing = mode is Mode.ENFORCE
    # With no role configured, audit-only has nothing to say about roles.
    configured = roles.can_give_a_role()

    async def health(request: Request) -> Response:
        return PlainTextResponse("ok")

    async def forward(request: Request) -> Response:
        request_id = uuid.uuid4().hex
        now = datetime.now(UTC)
        who = await authenticator.identify(request.headers)
        if isinstance(who, Rejected):
            # Nothing of the request is read, and nothing is sent on: an action that
            # cannot be put on a person is what the audit exists to prevent.
            return _refuse(audit, request, request_id, now, who.reason, mode)
        role = roles.role_of(who)
        plan = await _plan(request, request_id, now, record_run_config, who)
        if enforcing:
            verdict = judge(plan, role)
            if not verdict.allowed:
                # Nothing is sent on. A line for each event that was refused, and for a
                # request with none (a read, with no role) one of its own.
                for refusal in verdict.refusals:
                    audit.emit(
                        _refused(
                            request,
                            request_id,
                            now,
                            who,
                            role,
                            mode,
                            refusal.event,
                            refusal.required,
                        )
                    )
                return PlainTextResponse("Forbidden", status_code=HTTPStatus.FORBIDDEN)
        plan = Plan(
            [stamp(e, role, mode, configured=configured) for e in plan.events],
            plan.fields,
            plan.read_response,
        )
        # The answer is read only when it holds something for the events (a mutation,
        # a REST post); the rest of what passes is streamed as it comes.
        response, seen = await _forward_http(
            client,
            request,
            max_response if plan.read_response else None,
            authenticator.credential_headers,
        )
        _record(audit, plan, seen)
        return response

    async def forward_websocket(websocket: WebSocket) -> None:
        # The identity is checked when the connection is opened.
        who = await authenticator.identify(websocket.headers)
        if isinstance(who, Rejected):
            _refuse_websocket(audit, websocket, who.reason, mode)
            await websocket.close(code=WEBSOCKET_POLICY_CODE)
            return
        if enforcing and not judge(Plan([], [], False), roles.role_of(who)).allowed:
            audit.emit(
                _refused(
                    websocket,
                    uuid.uuid4().hex,
                    datetime.now(UTC),
                    who,
                    None,
                    mode,
                    None,
                    Role.VIEWER,
                )
            )
            await websocket.close(code=WEBSOCKET_POLICY_CODE)
            return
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


def _refuse(
    audit: AuditLog,
    request: Request,
    request_id: str,
    now: datetime,
    reason: Rejection,
    mode: Mode,
) -> Response:
    # 503 when the keys cannot be had: the operator should see a problem of the gate,
    # not a login that fails. The answer never says why; the record does.
    unavailable = reason is Rejection.KEYS_UNAVAILABLE
    status = HTTPStatus.SERVICE_UNAVAILABLE if unavailable else HTTPStatus.UNAUTHORIZED
    audit.emit(
        replace(
            unauthenticated_event(
                request, request_id=request_id, status=status, time=now, reason=reason
            ),
            mode=mode,
        )
    )
    if unavailable:
        return PlainTextResponse("Service Unavailable", status_code=status)
    return PlainTextResponse(
        "Unauthorized", status_code=status, headers={"WWW-Authenticate": "Bearer"}
    )


def _refuse_websocket(
    audit: AuditLog, websocket: WebSocket, reason: Rejection, mode: Mode
) -> None:
    audit.emit(
        replace(
            unauthenticated_event(
                websocket,
                request_id=uuid.uuid4().hex,
                status=None,
                time=datetime.now(UTC),
                reason=reason,
            ),
            mode=mode,
        )
    )


def _refused(
    connection: HTTPConnection,
    request_id: str,
    now: datetime,
    who: Identity,
    role: Role | None,
    mode: Mode,
    event: AuditEvent | None,
    required: Role | None,
) -> AuditEvent:
    """The line of a refusal by role: the event that was refused, or one of its own."""
    name = role.name if role else None
    needed = required.name if required else None
    if event is None:
        refused = refused_event(
            connection,
            request_id=request_id,
            status=None if isinstance(connection, WebSocket) else HTTPStatus.FORBIDDEN,
            time=now,
            identity=who,
            required=needed,
            role=name,
        )
    else:
        refused = replace(
            event,
            event_type=EventType.REFUSED,
            http_status=HTTPStatus.FORBIDDEN,
            # It did not run: an outcome of "unknown" would say that nobody knows.
            outcome=None,
            role=name,
            required_role=needed,
            allowed=False,
        )
    return replace(refused, mode=mode)


async def _plan(
    request: Request,
    request_id: str,
    now: datetime,
    record_run_config: bool,
    identity: Identity,
) -> Plan:
    # Before the request is sent, so that the answer can be read for what the request
    # holds. A failure here must not stop the request: in audit-only the gate passes it
    # on, and says that it could not read it.
    try:
        return await plan_events(
            request,
            request_id=request_id,
            time=now,
            record_run_config=record_run_config,
            identity=identity,
        )
    except Exception:
        logger.exception("could not read a request for the audit")
        event = unreadable_event(
            request,
            request_id=request_id,
            status=None,
            time=now,
            reason=Reason.INTERNAL_ERROR,
            identity=identity,
        )
        return Plan([event], [None], False)


def _record(audit: AuditLog, plan: Plan, seen: ResponseBody) -> None:
    # After the answer is known, so that the line says how it ended, and a request is
    # recorded when the upstream is down too.
    try:
        found = complete_events(plan, seen)
    except Exception:
        logger.exception("could not read an answer for the audit")
        found = [
            replace(e, http_status=seen.status, reason=Reason.INTERNAL_ERROR.value)
            for e in plan.events
        ]
    for event in found:
        audit.emit(event)


@dataclass
class _Buffered:
    body: bytes | None
    # What was taken from the answer and what is left of it, when it was not read whole.
    taken: list[bytes]
    rest: AsyncIterator[bytes] | None
    reason: ResponseReason | None


async def _read_body(upstream: httpx.Response, limit: int) -> _Buffered:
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


async def _forward_http(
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
            await _read_body(upstream, read_limit) if read_limit is not None else None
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


async def _forward_websocket(upstream_origin: str, websocket: WebSocket) -> None:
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
