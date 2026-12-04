from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Final

from dagster_access_gate.identity import Identity
from dagster_access_gate.mutations import Role, lookup
from dagster_access_gate.record import AuditEvent, EventType, Mode

if TYPE_CHECKING:
    from dagster_access_gate.events import Plan

# A REST post that reports an asset event needs what `reportRunlessAssetEvents` needs.
REST_POST_ROLE: Final = Role.EDITOR


@dataclass(frozen=True)
class RoleMap:
    """Who has which role, from the configuration. The highest role that applies wins, and none lowers another."""

    groups: Mapping[str, Role] = field(default_factory=dict)
    users: Mapping[str, Role] = field(default_factory=dict)
    default: Role | None = None

    def can_give_a_role(self) -> bool:
        return bool(self.groups or self.users or self.default is not None)

    def role_of(self, identity: Identity) -> Role | None:
        found: list[Role] = [
            self.groups[g] for g in identity.groups if g in self.groups
        ]
        # A user is found by the subject, exactly, or by the email, without regard to case.
        if identity.subject in self.users:
            found.append(self.users[identity.subject])
        if identity.email:
            wanted = identity.email.casefold()
            found.extend(
                role for name, role in self.users.items() if name.casefold() == wanted
            )
        if self.default is not None:
            found.append(self.default)
        return max(found, default=None)


@dataclass(frozen=True)
class Refusal:
    # The index of the mutation in the request, or None when it is not about one mutation.
    index: int | None
    # The role that was needed, or None when no role is enough (a request that cannot be read).
    required: Role | None
    # The event of the plan that was refused; None when the request had none (a read, with no role).
    event: AuditEvent | None = field(default=None, compare=False)


@dataclass(frozen=True)
class Verdict:
    allowed: bool
    refusals: tuple[Refusal, ...]


def judge(plan: "Plan", role: Role | None) -> Verdict:
    """Whether a request may go on for a user with this role, and what was refused.

    A user with no role is refused for everything. Reading needs the lowest role. A mutation needs the role
    of the table, one that the table does not know needs ADMIN, and a request with a mutation that is not
    allowed is refused whole. A request that cannot be read is refused for every role: what it holds is not
    known, and `enforce` does not let through what it cannot judge.
    """
    refusals: list[Refusal] = []
    for event in plan.events:
        required = required_role(event)
        if not _enough(role, required):
            refusals.append(Refusal(event.index, required, event))
    if role is None and not plan.events:
        refusals.append(Refusal(None, Role.VIEWER))
    return Verdict(allowed=not refusals, refusals=tuple(refusals))


def required_role(event: AuditEvent) -> Role | None:
    """The role that an event needs; None when no role is enough (an event that was not understood)."""
    if event.event_type is EventType.MUTATION:
        return lookup(event.operation or "").role
    if event.event_type is EventType.REST_POST:
        return REST_POST_ROLE
    return None


def _enough(role: Role | None, required: Role | None) -> bool:
    return role is not None and required is not None and role >= required


def stamp(
    event: AuditEvent, role: Role | None, mode: Mode, *, configured: bool
) -> AuditEvent:
    """The event with the mode, and what the role makes of it. Nothing is said of roles that are not configured."""
    if not configured:
        return replace(event, mode=mode)
    required = required_role(event)
    return replace(
        event,
        mode=mode,
        role=role.name if role else None,
        required_role=required.name if required else None,
        allowed=_enough(role, required),
    )
