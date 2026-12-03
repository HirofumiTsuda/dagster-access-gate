from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Final

from dagster_access_gate.analysis import RootField
from dagster_access_gate.record import Outcome

RUN_ID: Final = "runId"
BACKFILL_ID: Final = "backfillId"
TYPENAME: Final = "__typename"
MESSAGE: Final = "message"

# What the reader will look at in a result, so that a hostile or a huge response costs
# a bounded amount of work: how deep, how many ids, and how many values in all.
MAX_DEPTH: Final = 8
MAX_IDS: Final = 1000
MAX_NODES: Final = 100_000

ERROR_ENDINGS: Final = (
    "Error",
    "Failure",
    "Invalid",
    "NotFound",
    "NotSupported",
    "Conflict",
)
SUCCESS_ENDINGS: Final = ("Success", "Accepted", "Result")
# Result types of Dagster that say they worked but do not end like one.
SUCCESS_NAMES: Final = frozenset(
    {"Sensor", "Workspace", "WorkspaceLocationEntry", "DryRunInstigationTick"}
)


@dataclass(frozen=True)
class Result:
    outcome: Outcome
    result_type: str | None = None
    error_message: str | None = None
    run_ids: tuple[str, ...] = ()
    backfill_ids: tuple[str, ...] = ()


UNKNOWN: Final = Result(Outcome.UNKNOWN)


def classify(type_name: str) -> Outcome:
    """Whether a result type of Dagster is a success or an error, by how its name ends.

    A test lists every result type of the installed Dagster and fails for one that this
    cannot place, so that a new type is looked at by a person and not guessed.
    """
    if type_name.endswith(ERROR_ENDINGS):
        return Outcome.ERROR
    if type_name.endswith(SUCCESS_ENDINGS) or type_name in SUCCESS_NAMES:
        return Outcome.SUCCESS
    return Outcome.UNKNOWN


def read_results(body: object, fields: Sequence[RootField]) -> list[Result]:
    """The result of each mutation of a request, from the body of the response.

    A result is found by the key the response uses, which is the alias when the query
    gave one. Only the type, the ids, and the message of an error are taken from it,
    never the rest.
    """
    data, errors = _split(body)
    return [_read(data, errors, field.response_key) for field in fields]


def _split(body: object) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    if not isinstance(body, dict):
        return None, []
    data = body.get("data")
    errors = body.get("errors")
    return (
        data if isinstance(data, dict) else None,
        [e for e in errors if isinstance(e, dict)] if isinstance(errors, list) else [],
    )


def _error_message(errors: list[dict[str, Any]], key: str) -> tuple[bool, str | None]:
    """Whether an error is about this key (or about the whole request), and what it says."""
    about = [e for e in errors if _is_about(e, key)]
    messages = [m for e in about if isinstance(m := e.get(MESSAGE), str)]
    return bool(about), messages[0] if messages else None


def _is_about(error: dict[str, Any], key: str) -> bool:
    path = error.get("path")
    return not path or (isinstance(path, list) and path[0] == key)


def _read(
    data: dict[str, Any] | None, errors: list[dict[str, Any]], key: str
) -> Result:
    has_error, error_text = _error_message(errors, key)
    value = data.get(key) if data is not None else None
    if isinstance(value, dict):
        return _read_object(value, error_text)
    if value is None:
        return Result(Outcome.ERROR, error_message=error_text) if has_error else UNKNOWN
    if isinstance(value, bool | int | float | str):
        return Result(Outcome.SUCCESS)
    return UNKNOWN


def _read_object(value: dict[str, Any], error_text: str | None) -> Result:
    type_name = value.get(TYPENAME) if isinstance(value.get(TYPENAME), str) else None
    runs, backfills = _ids(value)
    if type_name:
        outcome = classify(type_name)
    else:
        outcome = Outcome.SUCCESS if runs or backfills else Outcome.UNKNOWN
    message = value.get(MESSAGE) if isinstance(value.get(MESSAGE), str) else None
    if outcome is Outcome.ERROR and message is None:
        message = error_text
    return Result(
        outcome,
        type_name,
        message if outcome is Outcome.ERROR else None,
        runs,
        backfills,
    )


def _ids(value: object) -> tuple[tuple[str, ...], tuple[str, ...]]:
    runs: dict[str, None] = {}
    backfills: dict[str, None] = {}
    budget = MAX_NODES

    def walk(node: object, depth: int) -> None:
        nonlocal budget
        budget -= 1
        if budget < 0 or depth > MAX_DEPTH:
            return
        if isinstance(node, dict):
            for name, item in node.items():
                if name in (RUN_ID, BACKFILL_ID):
                    if isinstance(item, str) and item:
                        bucket = runs if name == RUN_ID else backfills
                        if len(bucket) < MAX_IDS:
                            bucket[item] = None
                else:
                    walk(item, depth + 1)
        elif isinstance(node, list):
            for item in node:
                walk(item, depth + 1)

    walk(value, 0)
    return tuple(runs), tuple(backfills)
