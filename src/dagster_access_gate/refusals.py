"""The answers and the lines of a refusal: of a request whose user is not known (401, 503), and of one whose
role is not enough (403). Nothing of a refused request is sent on."""

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from http import HTTPStatus

from starlette.requests import HTTPConnection, Request
from starlette.responses import PlainTextResponse, Response
from starlette.websockets import WebSocket

from dagster_access_gate.audit import AuditLog
from dagster_access_gate.events import refused_event, unauthenticated_event
from dagster_access_gate.identity import Identity, Rejection
from dagster_access_gate.mutations import Role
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


def unauthenticated_websocket(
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


def _by_role(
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
            _by_role(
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


def refuse_websocket_by_role(
    audit: AuditLog, websocket: WebSocket, who: Identity, mode: Mode
) -> None:
    """The line of a WebSocket that is not let in because the user has no role; reading needs the lowest."""
    audit.emit(
        _by_role(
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
