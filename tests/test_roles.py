from datetime import UTC, datetime

import pytest

from dagster_access_gate.events import Plan
from dagster_access_gate.identity import Identity
from dagster_access_gate.mutations import Role, table
from dagster_access_gate.record import AuditEvent, EventType
from dagster_access_gate.roles import RoleMap, Verdict, judge

NOW = datetime(2026, 12, 4, tzinfo=UTC)


def identity(**changes: object) -> Identity:
    base: dict[str, object] = {
        "subject": "user-1",
        "email": "alice@example.com",
        "groups": (),
    }
    return Identity(**(base | changes))  # type: ignore[arg-type]


def role_of(roles: RoleMap, **changes: object) -> Role | None:
    return roles.role_of(identity(**changes))


def test_a_group_gives_its_role() -> None:
    roles = RoleMap(groups={"data-eng": Role.EDITOR})

    assert role_of(roles, groups=("data-eng",)) is Role.EDITOR


def test_the_highest_role_of_several_groups_wins() -> None:
    roles = RoleMap(
        groups={"analysts": Role.VIEWER, "data-eng": Role.EDITOR, "ops": Role.LAUNCHER}
    )

    assert role_of(roles, groups=("analysts", "data-eng", "ops")) is Role.EDITOR


def test_a_group_that_is_not_in_the_map_gives_nothing() -> None:
    roles = RoleMap(groups={"data-eng": Role.EDITOR})

    assert role_of(roles, groups=("marketing", "everyone")) is None


def test_no_groups_and_nothing_else_is_no_role() -> None:
    assert role_of(RoleMap(groups={"data-eng": Role.EDITOR})) is None


def test_group_names_are_matched_exactly() -> None:
    roles = RoleMap(groups={"Data-Eng": Role.EDITOR})

    assert role_of(roles, groups=("data-eng",)) is None


def test_a_user_is_found_by_the_subject() -> None:
    roles = RoleMap(users={"user-1": Role.ADMIN})

    assert role_of(roles) is Role.ADMIN
    assert role_of(roles, subject="user-2") is None


def test_the_subject_is_matched_exactly() -> None:
    assert role_of(RoleMap(users={"User-1": Role.ADMIN})) is None


def test_a_user_is_found_by_the_email_without_regard_to_case() -> None:
    roles = RoleMap(users={"Alice@Example.com": Role.LAUNCHER})

    assert role_of(roles) is Role.LAUNCHER
    assert role_of(roles, email="ALICE@EXAMPLE.COM") is Role.LAUNCHER


def test_a_user_with_no_email_is_not_found_by_one() -> None:
    assert role_of(RoleMap(users={"alice@example.com": Role.ADMIN}), email=None) is None


def test_the_default_role_is_for_everybody_who_is_identified() -> None:
    roles = RoleMap(default=Role.VIEWER)

    assert role_of(roles) is Role.VIEWER
    assert role_of(roles, subject="somebody-else", email=None) is Role.VIEWER


def test_the_highest_of_the_default_a_group_and_a_user_wins_and_none_lowers_another() -> (
    None
):
    roles = RoleMap(
        groups={"ops": Role.LAUNCHER},
        users={"user-1": Role.VIEWER},
        default=Role.VIEWER,
    )

    assert role_of(roles, groups=("ops",)) is Role.LAUNCHER, (
        "a user entry cannot take away what a group gives"
    )


def test_nobody_gets_a_role_from_an_empty_map() -> None:
    assert role_of(RoleMap()) is None
    assert RoleMap().can_give_a_role() is False


@pytest.mark.parametrize(
    "roles",
    [
        RoleMap(groups={"g": Role.VIEWER}),
        RoleMap(users={"u": Role.VIEWER}),
        RoleMap(default=Role.VIEWER),
    ],
)
def test_a_map_with_any_entry_can_give_a_role(roles: RoleMap) -> None:
    assert roles.can_give_a_role() is True


def event(
    event_type: EventType, operation: str | None = None, index: int | None = None
) -> AuditEvent:
    return AuditEvent(
        event_type=event_type,
        time=NOW,
        request_id="r",
        operation=operation,
        index=index,
    )


def mutation(name: str, index: int = 0) -> AuditEvent:
    return event(EventType.MUTATION, name, index)


def plan(*events: AuditEvent) -> Plan:
    return Plan(list(events), [None] * len(events), bool(events))


READ = plan()


def test_a_user_with_no_role_is_refused_even_for_reading() -> None:
    verdict = judge(READ, None)

    assert verdict.allowed is False
    assert [(r.index, r.required) for r in verdict.refusals] == [(None, Role.VIEWER)]


@pytest.mark.parametrize("role", list(Role))
def test_every_role_may_read(role: Role) -> None:
    assert judge(READ, role) == Verdict(allowed=True, refusals=())


def test_a_launcher_may_launch_and_a_viewer_may_not() -> None:
    assert judge(plan(mutation("launchRun")), Role.LAUNCHER).allowed is True

    refused = judge(plan(mutation("launchRun")), Role.VIEWER)
    assert refused.allowed is False
    assert [(r.index, r.required) for r in refused.refusals] == [(0, Role.LAUNCHER)]


def test_a_mutation_that_the_table_does_not_know_needs_admin() -> None:
    assert judge(plan(mutation("aBrandNewMutation")), Role.EDITOR).allowed is False
    assert judge(plan(mutation("aBrandNewMutation")), Role.ADMIN).allowed is True


def test_a_request_with_several_mutations_is_refused_whole_when_one_is_not_allowed() -> (
    None
):
    verdict = judge(
        plan(
            mutation("launchRun", 0),
            mutation("startSchedule", 1),
            mutation("terminateRun", 2),
        ),
        Role.LAUNCHER,
    )

    assert verdict.allowed is False
    assert [(r.index, r.required) for r in verdict.refusals] == [(1, Role.EDITOR)]


def test_every_mutation_that_is_not_allowed_is_in_the_refusals() -> None:
    verdict = judge(
        plan(
            mutation("startSchedule", 0),
            mutation("reloadWorkspace", 1),
            mutation("launchRun", 2),
        ),
        Role.VIEWER,
    )

    assert [r.index for r in verdict.refusals] == [0, 1, 2]


def test_a_rest_post_needs_editor() -> None:
    rest = event(EventType.REST_POST, "/report_asset_materialization/{asset_key}")

    assert judge(plan(rest), Role.LAUNCHER).allowed is False
    assert judge(plan(rest), Role.EDITOR).allowed is True


@pytest.mark.parametrize("role", list(Role))
def test_a_request_that_cannot_be_read_is_refused_for_every_role(role: Role) -> None:
    verdict = judge(plan(event(EventType.UNREADABLE)), role)

    assert verdict.allowed is False
    assert [(r.index, r.required) for r in verdict.refusals] == [(None, None)]


def test_an_unreadable_request_is_refused_even_to_a_user_with_no_role_with_one_refusal_for_it() -> (
    None
):
    verdict = judge(plan(event(EventType.UNREADABLE)), None)

    assert verdict.allowed is False
    assert len(verdict.refusals) == 1


@pytest.mark.parametrize("name", sorted(table()))
def test_each_mutation_of_the_table_is_allowed_to_its_role_and_to_those_above(
    name: str,
) -> None:
    needed = table()[name].role

    for role in Role:
        allowed = judge(plan(mutation(name)), role).allowed
        assert allowed is (role >= needed), (
            f"{name} needs {needed.name}; with {role.name} allowed={allowed}"
        )


@pytest.mark.parametrize("name", sorted(table()))
def test_each_mutation_of_the_table_is_refused_to_the_role_just_below_its_own_and_to_no_role(
    name: str,
) -> None:
    needed = table()[name].role
    below = [r for r in Role if r < needed]

    assert judge(plan(mutation(name)), None).allowed is False
    if below:
        assert judge(plan(mutation(name)), max(below)).allowed is False
