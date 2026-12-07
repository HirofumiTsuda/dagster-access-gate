import logging
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from http import HTTPMethod
from typing import Final

import httpx
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocket

from dagster_access_gate import http_forward, refusals, websocket_forward
from dagster_access_gate.audit import AuditLog, StdoutAuditLog
from dagster_access_gate.authn import Authenticator
from dagster_access_gate.events import (
    Plan,
    ResponseBody,
    complete_events,
    plan_events,
    unreadable_event,
)
from dagster_access_gate.identity import Identity, Rejected
from dagster_access_gate.policy import Policy
from dagster_access_gate.preflight import needs_a_preflight
from dagster_access_gate.reading import Reason
from dagster_access_gate.record import EventType, Mode
from dagster_access_gate.request_body import take_in
from dagster_access_gate.roles import judge, stamp

logger = logging.getLogger(__name__)

HEALTH_PATH: Final = "/health"
ANYTHING: Final = "/{path:path}"


def create_app(
    upstream: str,
    client: httpx.AsyncClient | None = None,
    audit: AuditLog | None = None,
    *,
    authenticator: Authenticator,
    policy: Policy | None = None,
) -> Starlette:
    client = client or http_forward.build_client(upstream)
    audit = audit or StdoutAuditLog()
    websocket_upstream = "ws" + upstream.removeprefix("http")
    policy = policy or Policy()
    mode, roles = policy.mode, policy.roles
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
            return refusals.unauthenticated(
                audit, request, request_id, now, who.reason, mode
            )
        role = roles.role_of(who)
        # After the identity (the line names the user, and a request with none is never read), before anything
        # reads the body.
        taken = await take_in(request, policy.max_request_body, policy.body_timeout)
        if isinstance(taken, Reason):
            return refusals.refuse_body(
                audit, request, request_id, now, who, role, mode, taken
            )
        request = taken
        plan = await _plan(request, request_id, now, policy.record_run_config, who)
        if enforcing and not policy.allow_simple_mutations:
            mutations = [e for e in plan.events if e.event_type is EventType.MUTATION]
            if mutations and not needs_a_preflight(request):
                # Before the role is asked: it is the way that the request was sent that is wrong.
                return refusals.refuse_simple_request(
                    audit, request, request_id, now, who, role, mode, mutations
                )
        if enforcing:
            verdict = judge(plan, role)
            if not verdict.allowed:
                # Nothing is sent on.
                return refusals.refuse_by_role(
                    audit, request, request_id, now, who, role, mode, verdict
                )
        plan = Plan(
            [stamp(e, role, mode, configured=configured) for e in plan.events],
            plan.fields,
            plan.read_response,
        )
        # The answer is read only when it holds something for the events (a mutation,
        # a REST post); the rest of what passes is streamed as it comes.
        response, seen = await http_forward.forward(
            client,
            request,
            policy.max_response if plan.read_response else None,
            authenticator.credential_headers,
        )
        _record(audit, plan, seen)
        return response

    async def forward_websocket(websocket: WebSocket) -> None:
        # The identity is checked when the connection is opened.
        who = await authenticator.identify(websocket.headers)
        if isinstance(who, Rejected):
            refusals.unauthenticated_websocket(audit, websocket, who.reason, mode)
            await websocket.close(code=websocket_forward.WEBSOCKET_POLICY_CODE)
            return
        if enforcing and not judge(Plan([], [], False), roles.role_of(who)).allowed:
            refusals.refuse_websocket_by_role(audit, websocket, who, mode)
            await websocket.close(code=websocket_forward.WEBSOCKET_POLICY_CODE)
            return
        await websocket_forward.forward(websocket_upstream, websocket)

    return Starlette(
        routes=[
            Route(HEALTH_PATH, health, methods=[HTTPMethod.GET]),
            Route(ANYTHING, forward, methods=list(HTTPMethod)),
            WebSocketRoute(ANYTHING, forward_websocket),
        ]
    )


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
