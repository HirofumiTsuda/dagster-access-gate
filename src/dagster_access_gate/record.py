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
# The longest a line may be once written. Below the 16 KB at which a container runtime
# splits a line, with room to spare: the characters of a field are cut by number, but
# written as ASCII a non-ASCII character is 6 or 12 characters, so a hostile line can
# be many times longer than the sum of its limits.
MAX_LINE: Final = 12288
# What a field keeps in the line when it was moved whole to overflow lines to fit.
KEEP_CHARS: Final = 16
KEEP_TARGETS: Final = 5
KEEP_TARGET_CHARS: Final = 32

_TEXT_FIELDS: Final = (
    "request_id",
    "sub",
    "email",
    "peer_ip",
    "forwarded_for",
    "method",
    "path",
    "operation",
    "alias",
    "operation_name",
    "result_type",
    "error_message",
    "detail",
    "run_config",
    "reason",
)
# The order of the fields in a line, for `truncated` (targets sits between error_message and detail).
_CUTTABLE_ORDER: Final = (
    "request_id",
    "sub",
    "email",
    "peer_ip",
    "forwarded_for",
    "method",
    "path",
    "operation",
    "alias",
    "operation_name",
    "result_type",
    "error_message",
    "targets",
    "detail",
    "run_config",
    "reason",
)
# Not shortened to fit: the overflow lines find their line by the request id.
_FIXED: Final = frozenset({"request_id"})


class EventType(StrEnum):
    MUTATION = "mutation"
    REST_POST = "rest_post"
    UNAUTHENTICATED = "unauthenticated"
    UNREADABLE = "unreadable"
    REFUSED = "refused"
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
    # The role of the user (its name), what the event needed, and whether that was enough. In
    # audit-only they say what enforce would have done; all three are None when no role is configured.
    role: str | None = None
    required_role: str | None = None
    allowed: bool | None = None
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

    @property
    def cuttable_values(self) -> dict[str, Any]:
        """The value of every field that may be cut, by name, as it was given."""
        values = {name: getattr(self, name) for name in _CUTTABLE_ORDER}
        values["targets"] = list(self.targets)
        return values

    def _build(self, max_run_config: int) -> tuple[dict[str, Any], dict[str, object]]:
        limits = {name: MAX_STRING for name in _TEXT_FIELDS}
        limits["error_message"] = MAX_ERROR_MESSAGE
        limits["run_config"] = max_run_config

        given = self.cuttable_values
        values: dict[str, Any] = {}
        # The whole original of every field that the line does not hold whole.
        originals: dict[str, object] = {}
        for name in _TEXT_FIELDS:
            original = given[name]
            if original is not None and len(original) > limits[name]:
                originals[name] = original
                values[name] = original[: limits[name]]
            else:
                values[name] = original
        if len(self.targets) > MAX_TARGETS or any(
            len(t) > MAX_STRING for t in self.targets
        ):
            originals["targets"] = list(self.targets)
        values["targets"] = [t[:MAX_STRING] for t in self.targets[:MAX_TARGETS]]

        record = self._record(values, originals)
        while len(_dump(record)) > MAX_LINE:
            shrink = self._largest_that_can_shrink(values)
            if shrink is None:
                break
            originals[shrink] = given[shrink]
            values[shrink] = _minimal(shrink, originals[shrink])
            record = self._record(values, originals)
        return record, originals

    def _largest_that_can_shrink(self, values: dict[str, Any]) -> str | None:
        best: tuple[int, str] | None = None
        given = self.cuttable_values
        for name in _CUTTABLE_ORDER:
            if name in _FIXED or values[name] is None:
                continue
            original = given[name]
            written = len(json.dumps(values[name]))
            if written > len(json.dumps(_minimal(name, original))) and (
                best is None or written > best[0]
            ):
                best = (written, name)
        return best[1] if best else None

    def _record(
        self, values: dict[str, Any], originals: dict[str, object]
    ) -> dict[str, Any]:
        # Built with a JSON serializer and never by joining strings: a user's text (an
        # email, a mutation name that the table does not know, a forwarded address)
        # then cannot end the line or add a field. The order of the fields is fixed.
        return {
            "schema_version": SCHEMA_VERSION,
            "event_type": self.event_type.value,
            "time": _format_time(self.time),
            "request_id": values["request_id"],
            "mode": self.mode.value,
            "role": self.role,
            "required_role": self.required_role,
            "allowed": self.allowed,
            "sub": values["sub"],
            "email": values["email"],
            "peer_ip": values["peer_ip"],
            "forwarded_for": values["forwarded_for"],
            "method": values["method"],
            "path": values["path"],
            "http_status": self.http_status,
            "index": self.index,
            "operation": values["operation"],
            "alias": values["alias"],
            "operation_name": values["operation_name"],
            "category": self.category.value if self.category else None,
            "outcome": self.outcome.value if self.outcome else None,
            "result_type": values["result_type"],
            "error_message": values["error_message"],
            "targets": values["targets"],
            "detail": values["detail"],
            "run_config": values["run_config"],
            "truncated": [name for name in _CUTTABLE_ORDER if name in originals],
            "reason": values["reason"],
        }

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


def _minimal(name: str, original: Any) -> Any:
    if name == "targets":
        return [t[:KEEP_TARGET_CHARS] for t in original[:KEEP_TARGETS]]
    return original[:KEEP_CHARS]


def _dump(record: dict[str, Any]) -> str:
    # ensure_ascii, so that a line has no character that a line-based collector might
    # split on (U+2028, U+0085) and no lone surrogate that could not be written as UTF-8.
    return json.dumps(record, ensure_ascii=True, separators=(",", ":"))


def _format_time(time: datetime) -> str:
    utc = time.astimezone(UTC)
    return f"{utc:%Y-%m-%dT%H:%M:%S}.{utc.microsecond // 1000:03d}Z"
