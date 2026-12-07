"""The answers and the lines of a refusal: of a request whose user is not known (401, 503), and of one whose
role is not enough (403). Nothing of a refused request is sent on."""

import uuid
from datetime import UTC, datetime
from http import HTTPStatus

from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response
from starlette.websockets import WebSocket

from dagster_access_gate.audit import AuditLog
from dagster_access_gate.events import refusal_event
from dagster_access_gate.identity import Identity, Rejection
from dagster_access_gate.mutations import Role
from dagster_access_gate.reading import Reason
from dagster_access_gate.record import AuditEvent, EventType, Mode
from dagster_access_gate.roles import Verdict


def unauthenticated(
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
        refusal_event(
            request,
            event_type=EventType.UNAUTHENTICATED,
            request_id=request_id,
            status=status,
            time=now,
            mode=mode,
            reason=reason.value,
        )
    )
    if unavailable:
        return PlainTextResponse("Service Unavailable", status_code=status)
    return PlainTextResponse(
        "Unauthorized", status_code=status, headers={"WWW-Authenticate": "Bearer"}
    )


def unauthenticated_websocket(
    audit: AuditLog, websocket: WebSocket, reason: Rejection, mode: Mode
) -> None:
    audit.emit(
        refusal_event(
            websocket,
            event_type=EventType.UNAUTHENTICATED,
            request_id=uuid.uuid4().hex,
            status=None,
            time=datetime.now(UTC),
            mode=mode,
            reason=reason.value,
        )
    )


def refuse_by_role(
    audit: AuditLog,
    request: Request,
    request_id: str,
    now: datetime,
    who: Identity,
    role: Role | None,
    mode: Mode,
    verdict: Verdict,
) -> Response:
    """403, with a line for each event that was refused, and for a request with none (a read, with no role) one of its own."""
    for refusal in verdict.refusals:
        audit.emit(
            refusal_event(
                request,
                event_type=EventType.REFUSED,
                request_id=request_id,
                status=HTTPStatus.FORBIDDEN,
                time=now,
                mode=mode,
                identity=who,
                role=role,
                required_role=refusal.required,
                allowed=False,
                of=refusal.event,
            )
        )
    return PlainTextResponse("Forbidden", status_code=HTTPStatus.FORBIDDEN)


def refuse_websocket_by_role(
    audit: AuditLog, websocket: WebSocket, who: Identity, mode: Mode
) -> None:
    """The line of a WebSocket that is not let in because the user has no role; reading needs the lowest."""
    audit.emit(
        refusal_event(
            websocket,
            event_type=EventType.REFUSED,
            request_id=uuid.uuid4().hex,
            status=None,
            time=datetime.now(UTC),
            mode=mode,
            identity=who,
            required_role=Role.VIEWER,
            allowed=False,
        )
    )


def refuse_body(
    audit: AuditLog,
    request: Request,
    request_id: str,
    now: datetime,
    who: Identity,
    role: Role | None,
    mode: Mode,
    reason: Reason,
) -> Response:
    """413 for a body that is too large, 408 for one that is too slow: a line of its own, and nothing is sent on.

    The limit protects the gate, so it holds in `audit-only` too.
    """
    status = (
        HTTPStatus.REQUEST_ENTITY_TOO_LARGE
        if reason is Reason.BODY_TOO_LARGE
        else HTTPStatus.REQUEST_TIMEOUT
    )
    audit.emit(
        refusal_event(
            request,
            event_type=EventType.UNREADABLE,
            request_id=request_id,
            status=status,
            time=now,
            mode=mode,
            reason=reason.value,
            identity=who,
            role=role,
        )
    )
    return PlainTextResponse(status.phrase, status_code=status)


def refuse_simple_request(
    audit: AuditLog,
    request: Request,
    request_id: str,
    now: datetime,
    who: Identity,
    role: Role | None,
    mode: Mode,
    mutations: list[AuditEvent],
) -> Response:
    """405 for a mutation sent by GET, 415 for one sent in a type that a browser sends with no preflight; a line for each mutation."""
    get = request.method == "GET"
    status = HTTPStatus.METHOD_NOT_ALLOWED if get else HTTPStatus.UNSUPPORTED_MEDIA_TYPE
    for event in mutations:
        audit.emit(
            refusal_event(
                request,
                event_type=EventType.REFUSED,
                request_id=request_id,
                status=status,
                time=now,
                mode=mode,
                reason=Reason.SIMPLE_REQUEST.value,
                identity=who,
                role=role,
                allowed=False,
                of=event,
            )
        )
    headers = {"Allow": "POST"} if get else None
    return PlainTextResponse(status.phrase, status_code=status, headers=headers)
