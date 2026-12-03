import json
from dataclasses import dataclass
from enum import IntEnum, StrEnum
from functools import cache
from importlib import resources
from typing import Final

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


class Role(IntEnum):
    VIEWER = 10
    LAUNCHER = 20
    EDITOR = 30
    ADMIN = 40


@dataclass(frozen=True)
class Entry:
    category: Category
    role: Role


# A mutation that the table does not know needs the highest role: the table is
# data that can fall behind a newer Dagster, and the safe error is a refusal.
UNKNOWN: Final = Entry(Category.OTHER, Role.ADMIN)


@cache
def table() -> dict[str, Entry]:
    raw = json.loads(
        resources.files("dagster_access_gate").joinpath(TABLE_FILE).read_text()
    )
    return {
        name: Entry(Category(e["category"]), Role[e["role"]])
        for name, e in raw["mutations"].items()
    }


def lookup(name: str) -> Entry:
    return table().get(name, UNKNOWN)
