import re
from datetime import datetime
from http import HTTPMethod
from typing import Final

from starlette.requests import Request

from dagster_access_gate.analysis import Analysis, analyze
from dagster_access_gate.mutations import Category, lookup
from dagster_access_gate.reading import Read, Reason, Unreadable, read_request
from dagster_access_gate.record import AuditEvent, EventType, Outcome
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


async def events_for(
    request: Request,
    *,
    request_id: str,
    status: int | None,
    time: datetime,
    record_run_config: bool = True,
) -> list[AuditEvent]:
    """The audit events of a request: one per mutation, one per REST post, or one for what cannot be read.

    A read-only query, a page of the UI and a GraphiQL page leave none.
    """
    path: str = request.scope["path"]
    is_graphql = path.endswith(GRAPHQL_SUFFIX)
    report = REPORT_PATH.match(path) if request.method == HTTPMethod.POST else None
    if not is_graphql and not report:
        return []

    def unreadable(reason: Reason) -> AuditEvent:
        return unreadable_event(
            request, request_id=request_id, status=status, time=time, reason=reason
        )

    if not is_ascii_target(request.scope):
        return [unreadable(Reason.NON_ASCII_TARGET)]
    if report:
        return [
            _event(
                request,
                request_id,
                status,
                time,
                EventType.REST_POST,
                operation=f"/report_asset_{report.group(1)}/{{asset_key}}",
                category=Category.ASSET,
                outcome=Outcome.UNKNOWN,
            )
        ]

    read = await read_request(request)
    if isinstance(read, Unreadable):
        return [] if read.reason is Reason.GRAPHIQL_PAGE else [unreadable(read.reason)]
    analysis = analyze(read.query, read.operation_name)
    if isinstance(analysis, Unreadable):
        return [unreadable(analysis.reason)]
    return _mutation_events(
        request, request_id, status, time, read, analysis, record_run_config
    )


def unreadable_event(
    request: Request,
    *,
    request_id: str,
    status: int | None,
    time: datetime,
    reason: Reason,
) -> AuditEvent:
    return _event(
        request, request_id, status, time, EventType.UNREADABLE, reason=reason.value
    )


def _mutation_events(
    request: Request,
    request_id: str,
    status: int | None,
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
                status,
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
    request: Request,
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
        method=request.method,
        path=request.scope["path"],
        http_status=status,
        **fields,  # type: ignore[arg-type]
    )
