"""The settings of the roles: the mode of the gate, who has which role, and the role of everybody else."""

from collections.abc import Mapping
from typing import Final

from dagster_access_gate.mutations import Role
from dagster_access_gate.record import Mode
from dagster_access_gate.roles import RoleMap
from dagster_access_gate.settings_error import SettingsError

MODE_VARIABLE: Final = "DAGSTER_ACCESS_GATE_MODE"
ROLES_GROUPS_VARIABLE: Final = "DAGSTER_ACCESS_GATE_ROLES_GROUPS"
ROLES_USERS_VARIABLE: Final = "DAGSTER_ACCESS_GATE_ROLES_USERS"
DEFAULT_ROLE_VARIABLE: Final = "DAGSTER_ACCESS_GATE_DEFAULT_ROLE"


def read_mode(value: str | None) -> Mode:
    if value is None:
        return Mode.AUDIT_ONLY
    try:
        return Mode(value.strip().lower())
    except ValueError:
        raise SettingsError(
            f"{MODE_VARIABLE} must be audit-only or enforce, got {value!r}"
        ) from None


def _role(name: str, variable: str, where: str) -> Role:
    try:
        return Role[name.strip().upper()]
    except KeyError:
        raise SettingsError(
            f"{variable}: {where} has {name!r}, which is not one of {[r.name for r in Role]}"
        ) from None


def _role_entries(value: str | None, variable: str) -> dict[str, Role]:
    """`name=ROLE,name=ROLE`: the role is what follows the last `=`, so a name may hold one; a name holds no comma."""
    entries: dict[str, Role] = {}
    for item in (value or "").split(","):
        if not item.strip():
            continue
        name, separator, role = item.rpartition("=")
        name = name.strip()
        if not separator or not name or not role.strip():
            raise SettingsError(
                f"{variable}: {item.strip()!r} is not of the form name=ROLE"
            )
        if name in entries:
            raise SettingsError(f"{variable}: {name!r} is given twice")
        entries[name] = _role(role, variable, item.strip())
    return entries


def read_roles(environ: Mapping[str, str]) -> RoleMap:
    default = environ.get(DEFAULT_ROLE_VARIABLE, "").strip()
    return RoleMap(
        groups=_role_entries(environ.get(ROLES_GROUPS_VARIABLE), ROLES_GROUPS_VARIABLE),
        users=_role_entries(environ.get(ROLES_USERS_VARIABLE), ROLES_USERS_VARIABLE),
        default=_role(default, DEFAULT_ROLE_VARIABLE, "the value") if default else None,
    )
