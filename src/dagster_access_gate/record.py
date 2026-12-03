import json
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Final

from dagster_access_gate.mutations import Category

SCHEMA_VERSION: Final = 1

MAX_STRING: Final = 256
MAX_ERROR_MESSAGE: Final = 200
MAX_TARGETS: Final = 100
MAX_RUN_CONFIG: Final = 8192


class EventType(StrEnum):
    MUTATION = "mutation"
    REST_POST = "rest_post"
    UNAUTHENTICATED = "unauthenticated"
    UNREADABLE = "unreadable"


class Mode(StrEnum):
    AUDIT_ONLY = "audit-only"
    ENFORCE = "enforce"


class Outcome(StrEnum):
    SUCCESS = "success"
    ERROR = "error"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class AuditEvent:
    event_type: EventType
    time: datetime
    request_id: str
    mode: Mode = Mode.AUDIT_ONLY
    sub: str | None = None
    email: str | None = None
    peer_ip: str | None = None
    forwarded_for: str | None = None
    method: str | None = None
    path: str | None = None
    http_status: int | None = None
    index: int | None = None
    operation: str | None = None
    alias: str | None = None
    operation_name: str | None = None
    category: Category | None = None
    outcome: Outcome | None = None
    result_type: str | None = None
    error_message: str | None = None
    targets: tuple[str, ...] = ()
    detail: str | None = None
    run_config: str | None = None
    reason: str | None = None

    def __post_init__(self) -> None:
        if self.time.tzinfo is None:
            raise ValueError("the time of an event needs a time zone")

    def to_line(self, max_run_config: int = MAX_RUN_CONFIG) -> str:
        # Built with a JSON serializer and never by joining strings: a user's text (an
        # email, a mutation name that the table does not know, a forwarded address)
        # then cannot end the line or add a field. ensure_ascii, so that a line has no
        # character that a line-based collector might split on (U+2028, U+0085) and no
        # lone surrogate that could not be written out as UTF-8.
        record: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "event_type": self.event_type.value,
            "time": _format_time(self.time),
            "request_id": _cut(self.request_id),
            "mode": self.mode.value,
            "sub": _cut(self.sub),
            "email": _cut(self.email),
            "peer_ip": _cut(self.peer_ip),
            "forwarded_for": _cut(self.forwarded_for),
            "method": _cut(self.method),
            "path": _cut(self.path),
            "http_status": self.http_status,
            "index": self.index,
            "operation": _cut(self.operation),
            "alias": _cut(self.alias),
            "operation_name": _cut(self.operation_name),
            "category": self.category.value if self.category else None,
            "outcome": self.outcome.value if self.outcome else None,
            "result_type": _cut(self.result_type),
            "error_message": _cut(self.error_message, MAX_ERROR_MESSAGE),
            "targets": [_cut(t) for t in self.targets[:MAX_TARGETS]],
            "detail": _cut(self.detail),
            "run_config": _cut(self.run_config, max_run_config),
            "config_truncated": None
            if self.run_config is None
            else len(self.run_config) > max_run_config,
            "reason": _cut(self.reason),
        }
        return json.dumps(record, ensure_ascii=True, separators=(",", ":"))


def _cut(text: str | None, limit: int = MAX_STRING) -> str | None:
    return None if text is None else text[:limit]


def _format_time(time: datetime) -> str:
    utc = time.astimezone(UTC)
    return f"{utc:%Y-%m-%dT%H:%M:%S}.{utc.microsecond // 1000:03d}Z"
