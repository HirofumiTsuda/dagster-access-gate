import json
import re
from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum
from http import HTTPMethod, HTTPStatus
from typing import Any, Final

from starlette.requests import HTTPConnection, Request

from dagster_access_gate.analysis import Analysis, RootField, analyze
from dagster_access_gate.identity import Identity
from dagster_access_gate.mutations import Category, Role, lookup
from dagster_access_gate.reading import Read, Reason, Unreadable, read_request
from dagster_access_gate.record import AuditEvent, EventType, Mode, Outcome
from dagster_access_gate.results import read_results
from dagster_access_gate.target import is_ascii_target
from dagster_access_gate.targets import extract

# The webserver can be served under a path prefix (`--path-prefix`), so a path is
# recognised by its end and the prefix is not guessed. A path that only looks like
# these (and is not one) costs a line of noise; one that is missed would cost a hole.
GRAPHQL_SUFFIX: Final = "/graphql"
REPORT_PATH: Final = re.compile(
    r"^.*/report_asset_(materialization|check|observation)/.+$"
)
FORWARDED_FOR: Final = "X-Forwarded-For"


class ResponseReason(StrEnum):
    """Why the answer of the upstream was not read."""

    TOO_LARGE = "response_too_large"
    COMPRESSED = "response_compressed"
    NOT_JSON = "response_not_json"
    NO_RESPONSE = "no_response"


@dataclass(frozen=True)
class ResponseBody:
    """What the gate saw of the answer: its status, its body if it read it, else why not."""

    status: int | None
    body: bytes | None = None
    reason: ResponseReason | None = None


@dataclass(frozen=True)
class Plan:
    """The events of a request, made before the answer is known, and what the answer will fill in."""

    events: list[AuditEvent]
    # The field behind each event that is a mutation, in the same order; None for the others.
    fields: list[RootField | None]
    # Whether the answer holds anything for the events (it does for a mutation or a REST post).
    read_response: bool


async def plan_events(
    request: Request,
    *,
    request_id: str,
    time: datetime,
    record_run_config: bool = True,
    identity: Identity | None = None,
) -> Plan:
    """The events of a request, each naming the user when the gate knows who it is."""
    plan = await _plan_events(
        request,
        request_id=request_id,
        time=time,
        record_run_config=record_run_config,
    )
    if identity is None:
        return plan
    return Plan(
        [_named(e, identity) for e in plan.events], plan.fields, plan.read_response
    )


def _named(event: AuditEvent, identity: Identity) -> AuditEvent:
    return replace(event, sub=identity.subject, email=identity.email)


async def _plan_events(
    request: Request,
    *,
    request_id: str,
    time: datetime,
    record_run_config: bool,
) -> Plan:
    """The audit events of a request: one per mutation, one per REST post, or one for what cannot be read.

    A read-only query, a page of the UI and a GraphiQL page leave none.
    """
    path: str = request.scope["path"]
    is_graphql = path.endswith(GRAPHQL_SUFFIX)
    report = REPORT_PATH.match(path) if request.method == HTTPMethod.POST else None
    if not is_graphql and not report:
        return Plan([], [], False)

    def unreadable(reason: Reason) -> Plan:
        event = unreadable_event(
            request, request_id=request_id, status=None, time=time, reason=reason
        )
        return Plan([event], [None], False)

    if not is_ascii_target(request.scope):
        return unreadable(Reason.NON_ASCII_TARGET)
    if report:
        event = _event(
            request,
            request_id,
            None,
            time,
            EventType.REST_POST,
            operation=f"/report_asset_{report.group(1)}/{{asset_key}}",
            category=Category.ASSET,
            outcome=Outcome.UNKNOWN,
        )
        return Plan([event], [None], True)

    read = await read_request(request)
    if isinstance(read, Unreadable):
        return (
            Plan([], [], False)
            if read.reason is Reason.GRAPHIQL_PAGE
            else unreadable(read.reason)
        )
    analysis = analyze(read.query, read.operation_name)
    if isinstance(analysis, Unreadable):
        return unreadable(analysis.reason)
    events = _mutation_events(
        request, request_id, time, read, analysis, record_run_config
    )
    return Plan(events, list(analysis.mutations), bool(events))


def complete_events(plan: Plan, response: ResponseBody) -> list[AuditEvent]:
    """The events with the status, and, from the body of the answer, the outcome of each mutation."""
    parsed, reason = _parse(response)
    mutations = [f for f in plan.fields if f is not None]
    results = iter(read_results(parsed, mutations))
    completed: list[AuditEvent] = []
    for event, field in zip(plan.events, plan.fields, strict=True):
        event = replace(event, http_status=response.status)
        if field is not None:
            event = _with_result(event, next(results), reason)
        elif event.event_type is EventType.REST_POST:
            event = _rest_outcome(event, response, parsed)
        completed.append(event)
    return completed


async def events_for(
    request: Request,
    *,
    request_id: str,
    status: int | None,
    time: datetime,
    record_run_config: bool = True,
) -> list[AuditEvent]:
    """The events of a request when the body of the answer is not looked at."""
    plan = await plan_events(
        request,
        request_id=request_id,
        time=time,
        record_run_config=record_run_config,
    )
    return complete_events(plan, ResponseBody(status))


def _parse(response: ResponseBody) -> tuple[Any, ResponseReason | None]:
    if response.body is None:
        return None, response.reason
    try:
        return json.loads(response.body), None
    except ValueError:
        return None, ResponseReason.NOT_JSON


def _with_result(
    event: AuditEvent, result: Any, reason: ResponseReason | None
) -> AuditEvent:
    if reason is not None:
        return replace(event, reason=reason.value)
    known = set(event.targets)
    added = [
        t
        for t in (
            *(f"run:{i}" for i in result.run_ids),
            *(f"backfill:{i}" for i in result.backfill_ids),
        )
        if t not in known
    ]
    return replace(
        event,
        outcome=result.outcome,
        result_type=result.result_type,
        error_message=result.error_message,
        targets=(*event.targets, *added),
    )


def _rest_outcome(event: AuditEvent, response: ResponseBody, parsed: Any) -> AuditEvent:
    status = response.status
    if response.reason is ResponseReason.NO_RESPONSE:
        # The gate answered for the upstream (502, 504): nobody knows whether it ran.
        return replace(event, reason=response.reason.value)
    if status is None:
        return event
    if status < HTTPStatus.BAD_REQUEST:
        return replace(event, outcome=Outcome.SUCCESS)
    message = parsed.get("error") if isinstance(parsed, dict) else None
    return replace(
        event,
        outcome=Outcome.ERROR,
        error_message=message if isinstance(message, str) else None,
    )


def unreadable_event(
    request: Request,
    *,
    request_id: str,
    status: int | None,
    time: datetime,
    reason: Reason,
    identity: Identity | None = None,
) -> AuditEvent:
    event = _event(
        request, request_id, status, time, EventType.UNREADABLE, reason=reason.value
    )
    return _named(event, identity) if identity else event


def refusal_event(
    connection: HTTPConnection,
    *,
    event_type: EventType,
    request_id: str,
    status: int | None,
    time: datetime,
    mode: Mode,
    reason: str | None = None,
    identity: Identity | None = None,
    role: Role | None = None,
    required_role: Role | None = None,
    allowed: bool | None = None,
    of: AuditEvent | None = None,
) -> AuditEvent:
    """The line of any refusal, built in one place.

    What every refusal has is set here: the mode, the status, and no outcome (it did not run, and
    "unknown" would say that nobody knows). The user is named only when the gate knows who it is: a
    request with no verified identity is not put on anybody. `of` is the event of the request that
    was refused, when it has one; otherwise the line is one of its own.
    """
    event = of or _event(connection, request_id, status, time, event_type)
    event = replace(
        event,
        event_type=event_type,
        http_status=status,
        outcome=None,
        mode=mode,
        reason=reason or event.reason,
        role=role.name if role else None,
        required_role=required_role.name if required_role else None,
        allowed=allowed,
    )
    return _named(event, identity) if identity else event


def _mutation_events(
    request: Request,
    request_id: str,
    time: datetime,
    read: Read,
    analysis: Analysis,
    record_run_config: bool,
) -> list[AuditEvent]:
    operation_name = (
        read.operation_name if isinstance(read.operation_name, str) else None
    )
    events: list[AuditEvent] = []
    for index, field in enumerate(analysis.mutations):
        extracted = extract(field, read.variables)
        events.append(
            _event(
                request,
                request_id,
                None,
                time,
                EventType.MUTATION,
                index=index,
                operation=field.name,
                alias=field.alias,
                operation_name=operation_name,
                category=lookup(field.name).category,
                outcome=Outcome.UNKNOWN,
                targets=extracted.targets,
                detail=extracted.detail,
                run_config=extracted.run_config if record_run_config else None,
            )
        )
    return events


def _event(
    request: HTTPConnection,
    request_id: str,
    status: int | None,
    time: datetime,
    event_type: EventType,
    **fields: object,
) -> AuditEvent:
    return AuditEvent(
        event_type=event_type,
        time=time,
        request_id=request_id,
        peer_ip=request.client.host if request.client else None,
        forwarded_for=request.headers.get(FORWARDED_FOR),
        # A WebSocket has no method of its own.
        method=request.scope.get("method", "WEBSOCKET"),
        path=request.scope["path"],
        http_status=status,
        **fields,  # type: ignore[arg-type]
    )
