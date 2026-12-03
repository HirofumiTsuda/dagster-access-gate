import hashlib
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
# What a cut leaves over is written as extra lines, in chunks of this many characters
# (an escaped chunk stays well below the 16 KB at which a container runtime splits a line).
OVERFLOW_CHUNK: Final = 4096
# A value whose JSON text is longer than this is not written out: only its length and
# its hash are, so that the loss is known and bounded.
MAX_OVERFLOW: Final = 1_048_576


class EventType(StrEnum):
    MUTATION = "mutation"
    REST_POST = "rest_post"
    UNAUTHENTICATED = "unauthenticated"
    UNREADABLE = "unreadable"
    OVERFLOW = "overflow"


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
        return _dump(self._build(max_run_config)[0])

    def overflow_lines(self, max_run_config: int = MAX_RUN_CONFIG) -> list[str]:
        """What the main line had to cut, whole, so that nothing is lost.

        Each cut field is written as the JSON text of its original value, in chunks, as
        lines of their own. A reader joins the chunks of one field in order and parses
        the text to get the value back; the hash says it was joined right.
        """
        originals = self._build(max_run_config)[1]
        lines: list[str] = []
        for field, original in originals.items():
            lines.extend(self._overflow(field, original))
        return lines

    def to_lines(self, max_run_config: int = MAX_RUN_CONFIG) -> list[str]:
        return [self.to_line(max_run_config), *self.overflow_lines(max_run_config)]

    def _build(self, max_run_config: int) -> tuple[dict[str, Any], dict[str, object]]:
        cut: list[str] = []
        originals: dict[str, object] = {}

        def text(
            name: str,
            value: str | None,
            limit: int = MAX_STRING,
            keep_rest: bool = True,
        ) -> str | None:
            if value is None or len(value) <= limit:
                return value
            cut.append(name)
            if keep_rest:
                originals[name] = value
            return value[:limit]

        def targets() -> list[str]:
            if len(self.targets) > MAX_TARGETS or any(
                len(t) > MAX_STRING for t in self.targets
            ):
                cut.append("targets")
                originals["targets"] = list(self.targets)
            return [t[:MAX_STRING] for t in self.targets[:MAX_TARGETS]]

        # Built with a JSON serializer and never by joining strings: a user's text (an
        # email, a mutation name that the table does not know, a forwarded address)
        # then cannot end the line or add a field. The order of the fields is fixed.
        record: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "event_type": self.event_type.value,
            "time": _format_time(self.time),
            "request_id": text("request_id", self.request_id),
            "mode": self.mode.value,
            "sub": text("sub", self.sub),
            "email": text("email", self.email),
            "peer_ip": text("peer_ip", self.peer_ip),
            "forwarded_for": text("forwarded_for", self.forwarded_for),
            "method": text("method", self.method),
            "path": text("path", self.path),
            "http_status": self.http_status,
            "index": self.index,
            "operation": text("operation", self.operation),
            "alias": text("alias", self.alias),
            "operation_name": text("operation_name", self.operation_name),
            "category": self.category.value if self.category else None,
            "outcome": self.outcome.value if self.outcome else None,
            "result_type": text("result_type", self.result_type),
            # Cut by policy, not for size: an error message can hold a secret
            # (docs/design.md), so the rest is not written anywhere.
            "error_message": text(
                "error_message", self.error_message, MAX_ERROR_MESSAGE, keep_rest=False
            ),
            "targets": targets(),
            "detail": text("detail", self.detail),
            "run_config": text("run_config", self.run_config, max_run_config),
            "truncated": cut,
            "reason": text("reason", self.reason),
        }
        return record, originals

    def _overflow(self, field: str, original: object) -> list[str]:
        value = json.dumps(original, ensure_ascii=True, separators=(",", ":"))
        digest = hashlib.sha256(value.encode("ascii")).hexdigest()
        chunks: list[str | None] = (
            [
                value[i : i + OVERFLOW_CHUNK]
                for i in range(0, len(value), OVERFLOW_CHUNK)
            ]
            if len(value) <= MAX_OVERFLOW
            else []
        )
        base = {
            "schema_version": SCHEMA_VERSION,
            "event_type": EventType.OVERFLOW.value,
            "time": _format_time(self.time),
            "request_id": self.request_id[:MAX_STRING],
            "index": self.index,
            "field": field,
        }
        if not chunks:
            return [
                _dump(
                    {
                        **base,
                        "part": 0,
                        "parts": 0,
                        "length": len(value),
                        "sha256": digest,
                        "chunk": None,
                    }
                )
            ]
        return [
            _dump(
                {
                    **base,
                    "part": n,
                    "parts": len(chunks),
                    "length": len(value),
                    "sha256": digest,
                    "chunk": chunk,
                }
            )
            for n, chunk in enumerate(chunks, start=1)
        ]


def _dump(record: dict[str, Any]) -> str:
    # ensure_ascii, so that a line has no character that a line-based collector might
    # split on (U+2028, U+0085) and no lone surrogate that could not be written as UTF-8.
    return json.dumps(record, ensure_ascii=True, separators=(",", ":"))


def _format_time(time: datetime) -> str:
    utc = time.astimezone(UTC)
    return f"{utc:%Y-%m-%dT%H:%M:%S}.{utc.microsecond // 1000:03d}Z"
