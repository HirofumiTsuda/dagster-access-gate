import json
from dataclasses import dataclass
from enum import IntEnum, StrEnum
from functools import cache
from importlib import resources
from typing import Any, Final

TABLE_FILE: Final = "mutations.json"


class Category(StrEnum):
    LAUNCH = "launch"
    TERMINATE = "terminate"
    DELETE = "delete"
    BACKFILL = "backfill"
    SCHEDULE = "schedule"
    SENSOR = "sensor"
    ASSET = "asset"
    PARTITION = "partition"
    CONCURRENCY = "concurrency"
    WORKSPACE = "workspace"
    COMPONENT = "component"
    UI = "ui"
    OTHER = "other"


class TargetKind(StrEnum):
    RUN = "run"
    BACKFILL = "backfill"
    JOB = "job"
    SCHEDULE = "schedule"
    SCHEDULE_ID = "schedule_id"
    SENSOR = "sensor"
    SENSOR_ID = "sensor_id"
    ASSET = "asset"
    PARTITION = "partition"
    PARTITION_SET = "partition_set"
    LOCATION = "location"
    CONCURRENCY = "concurrency"
    COMPONENT = "component"


class Role(IntEnum):
    VIEWER = 10
    LAUNCHER = 20
    EDITOR = 30
    ADMIN = 40


@dataclass(frozen=True)
class TargetSpec:
    """Where to read one kind of target in the arguments of a mutation.

    `parts` are joined with `/` into `kind:part/part`; each part is a list of
    alternative paths, the first that has a value wins, and a target with a part that
    has none is dropped. A path is names joined by dots, from the arguments (or from
    the element when `each` is set); `.` is the element itself and a leading `$` is the
    arguments again. A value that is a list of strings (an asset key) is joined with `/`.
    `each` is the path of a list: one target for each element.
    """

    kind: TargetKind
    parts: tuple[tuple[str, ...], ...]
    each: str | None = None


@dataclass(frozen=True)
class RunConfigSpec:
    """Where the run config of a launch is: a path, and `each` for a list of launches."""

    path: str
    each: str | None = None


@dataclass(frozen=True)
class Entry:
    category: Category
    role: Role
    targets: tuple[TargetSpec, ...] = ()
    # Paths of the arguments whose value is a short change, written `name=value`.
    detail: tuple[str, ...] = ()
    run_config: RunConfigSpec | None = None


# A mutation that the table does not know needs the highest role: the table is
# data that can fall behind a newer Dagster, and the safe error is a refusal.
UNKNOWN: Final = Entry(Category.OTHER, Role.ADMIN)


@cache
def table() -> dict[str, Entry]:
    raw = json.loads(
        resources.files("dagster_access_gate").joinpath(TABLE_FILE).read_text()
    )
    return {name: _entry(e) for name, e in raw["mutations"].items()}


def _entry(raw: dict[str, Any]) -> Entry:
    return Entry(
        Category(raw["category"]),
        Role[raw["role"]],
        tuple(
            TargetSpec(
                TargetKind(t["kind"]),
                tuple(tuple(alternatives) for alternatives in t["parts"]),
                t.get("each"),
            )
            for t in raw.get("targets", [])
        ),
        tuple(raw.get("detail", [])),
        RunConfigSpec(**raw["run_config"]) if "run_config" in raw else None,
    )


def lookup(name: str) -> Entry:
    return table().get(name, UNKNOWN)
