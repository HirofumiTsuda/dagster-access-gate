import json
from importlib import resources

import pytest
from dagster_graphql.schema import create_schema
from graphql import GraphQLType, get_named_type

from dagster_access_gate.mutations import Category, Role, lookup, table


def installed_mutations() -> set[str]:
    return set(create_schema().graphql_schema.mutation_type.fields)


def test_the_table_knows_every_mutation_of_the_installed_dagster() -> None:
    unknown = sorted(installed_mutations() - set(table()))

    assert unknown == [], (
        f"a mutation of this Dagster is not in mutations.json: {unknown}"
    )


def test_the_installed_dagster_has_mutations_at_all() -> None:
    assert len(installed_mutations()) > 30, (
        "the schema could not be read, so the test above says nothing"
    )


def test_every_entry_has_a_known_category_and_role() -> None:
    raw = json.loads(
        resources.files("dagster_access_gate").joinpath("mutations.json").read_text()
    )

    for name, entry in raw["mutations"].items():
        assert (
            {"category", "role"}
            <= set(entry)
            <= {"category", "role", "targets", "detail", "run_config"}
        ), name
        assert entry["category"] in {c.value for c in Category}, name
        assert entry["role"] in {r.name for r in Role}, name


def test_a_mutation_that_is_not_in_the_table_is_category_other_and_needs_admin() -> (
    None
):
    entry = lookup("aMutationThatDoesNotExist")

    assert (entry.category, entry.role) == (Category.OTHER, Role.ADMIN)


@pytest.mark.parametrize(
    ("name", "category"),
    [
        ("launchRun", Category.LAUNCH),
        ("launchRunReexecution", Category.LAUNCH),
        ("terminateRun", Category.TERMINATE),
        ("deleteRun", Category.DELETE),
        ("launchPartitionBackfill", Category.BACKFILL),
        ("startSchedule", Category.SCHEDULE),
        ("startSensor", Category.SENSOR),
        ("wipeAssets", Category.ASSET),
        ("setConcurrencyLimit", Category.CONCURRENCY),
        ("reloadWorkspace", Category.WORKSPACE),
        ("setAppManagedComponent", Category.COMPONENT),
        ("logTelemetry", Category.UI),
    ],
)
def test_the_category_of_the_mutations_that_matter(
    name: str, category: Category
) -> None:
    assert lookup(name).category == category


def test_the_roles_are_ordered_from_viewer_to_admin() -> None:
    assert Role.VIEWER < Role.LAUNCHER < Role.EDITOR < Role.ADMIN


def test_launching_and_terminating_need_launcher_and_a_reload_needs_editor() -> None:
    assert lookup("launchRun").role == Role.LAUNCHER
    assert lookup("terminateRun").role == Role.LAUNCHER
    assert lookup("reloadWorkspace").role == Role.EDITOR


def _input_type(type_: GraphQLType) -> object:
    return get_named_type(type_)


def _path_exists_in_schema(mutation: str, path: str) -> bool:
    """Does `path` (names joined by dots) lead to a field of the arguments of `mutation`?"""
    from graphql import GraphQLInputObjectType

    field = create_schema().graphql_schema.mutation_type.fields[mutation]
    names = [n for n in path.lstrip("$").split(".") if n]
    if not names:
        return True
    argument = field.args.get(names[0])
    if argument is None:
        return False
    current = _input_type(argument.type)
    for name in names[1:]:
        if (
            not isinstance(current, GraphQLInputObjectType)
            or name not in current.fields
        ):
            return False
        current = _input_type(current.fields[name].type)
    return True


def _spec_paths(name: str) -> list[tuple[str, str]]:
    """Every (kind or detail, absolute path) that mutations.json says to read, for one mutation."""
    entry = lookup(name)
    found: list[tuple[str, str]] = []
    for spec in entry.targets:
        for alternatives in spec.parts:
            for path in alternatives:
                absolute = (
                    path
                    if path.startswith("$") or not spec.each
                    else f"{spec.each}.{path}"
                )
                found.append(
                    (spec.kind, absolute.removesuffix("[]").lstrip("$").strip("."))
                )
        if spec.each:
            found.append((spec.kind, spec.each))
    found.extend(("detail", path) for path in entry.detail)
    if entry.run_config:
        config = entry.run_config
        found.append(("run_config", config.each or config.path))
        if config.each:
            found.append(("run_config", f"{config.each}.{config.path}"))
    return found


@pytest.mark.parametrize("name", sorted(installed_mutations()))
def test_every_argument_that_the_table_reads_exists_in_the_installed_dagster(
    name: str,
) -> None:
    for kind, path in _spec_paths(name):
        assert _path_exists_in_schema(name, path), (
            f"{name}: {kind} reads {path!r}, which this Dagster does not have"
        )


def test_the_targets_that_the_table_reads_are_not_empty_for_the_mutations_that_act_on_something() -> (
    None
):
    nothing = {
        "reloadWorkspace",
        "logTelemetry",
        "setNuxSeen",
        "setAutoMaterializePaused",
    }

    missing = sorted(
        n for n in installed_mutations() - nothing if not lookup(n).targets
    )

    assert missing == [], f"these mutations have no target in mutations.json: {missing}"


def test_a_target_kind_is_one_of_the_known_kinds() -> None:
    from dagster_access_gate.mutations import TargetKind

    kinds = {spec.kind for entry in table().values() for spec in entry.targets}

    assert kinds <= set(TargetKind)


def _result_types() -> set[str]:
    from graphql import GraphQLObjectType, GraphQLUnionType

    names: set[str] = set()
    for field in create_schema().graphql_schema.mutation_type.fields.values():
        named = get_named_type(field.type)
        if isinstance(named, GraphQLUnionType):
            names.update(t.name for t in named.types)
        elif isinstance(named, GraphQLObjectType):
            names.add(named.name)
    return names


def test_every_result_type_of_the_installed_dagster_is_known_to_be_a_success_or_an_error() -> (
    None
):
    from dagster_access_gate.record import Outcome
    from dagster_access_gate.results import classify

    unknown = sorted(n for n in _result_types() if classify(n) is Outcome.UNKNOWN)

    assert unknown == [], (
        f"these result types are neither a success nor an error to the gate: {unknown}"
    )


# The role that each mutation needs, written out here on purpose and not read from the table, so that the table
# cannot change without a test saying so.
#
# Where the roles come from (D13, decided 2026-12-04): Dagster+ is the authority, in this order.
# 1. The page "User roles and permissions" of Dagster+
#    (https://docs.dagster.io/deployment/dagster-plus/authentication-and-access-control/rbac/user-roles-permissions,
#    read on 2026-12-04; it shows "Latest (1.13.31)" and no date).
# 2. The changelog of Dagster, 1.8.9, "Dagster Plus": "users with Launcher permissions for a particular code location
#    were not able to cancel backfills" was a bug, so a Launcher cancels backfills.
# 3. Which permission a mutation asks for is in the code of Dagster itself (dagster._core.workspace.permissions and
#    the `assert_permission_*` calls of the mutations), and the roles of Dagster+ are sets of those permissions.
# 4. Where Dagster+ says nothing, the role is the most restrictive that fits (Editor, or Admin for what is only in
#    Dagster+) and is marked unverified in PERMISSION_ROLES. dagster-authkit
#    (https://github.com/maltzsama/dagster-authkit/blob/134f32959b1b5ed7dc8cf2fa82ac520ed9c55953/dagster_authkit/auth/backends/base.py)
#    is only a second opinion: where it differs from Dagster+, Dagster+ wins.
EXPECTED_ROLES = {
    **dict.fromkeys(
        [
            "launchRun",
            "launchPipelineExecution",
            "launchRunReexecution",
            "launchPipelineReexecution",
            "terminateRun",
            "terminatePipelineExecution",
            "terminateRuns",
            "deleteRun",
            "deletePipelineRun",
            "launchMultipleRuns",
            "cancelPartitionBackfill",
        ],
        "LAUNCHER",
    ),
    **dict.fromkeys(
        [
            "startSchedule",
            "stopRunningSchedule",
            "resetSchedule",
            "scheduleDryRun",
            "startSensor",
            "stopSensor",
            "resetSensor",
            "setSensorCursor",
            "sensorDryRun",
            "wipeAssets",
            "reportRunlessAssetEvents",
            "reportAssetCheckEvaluations",
            "setAutoMaterializePaused",
            "launchPartitionBackfill",
            "launchBackfill",
            "resumePartitionBackfill",
            "reexecutePartitionBackfill",
            "addDynamicPartition",
            "deleteDynamicPartitions",
            "setConcurrencyLimit",
            "deleteConcurrencyLimit",
            "freeConcurrencySlotsForRun",
            "freeConcurrencySlots",
            "reloadRepositoryLocation",
            "reloadWorkspace",
            "shutdownRepositoryLocation",
        ],
        "EDITOR",
    ),
    **dict.fromkeys(
        [
            "deleteAppManagedComponent",
            "setAppManagedComponent",
            "refreshComponentState",
        ],
        "ADMIN",
    ),
    **dict.fromkeys(["logTelemetry", "setNuxSeen"], "VIEWER"),
}


def test_every_mutation_needs_the_role_that_dagster_plus_gives_it() -> None:
    wrong = {
        name: (lookup(name).role.name, role)
        for name, role in EXPECTED_ROLES.items()
        if lookup(name).role.name != role
    }

    assert wrong == {}, f"(role in the table, role expected): {wrong}"


def test_the_expected_roles_cover_every_mutation_of_the_installed_dagster() -> None:
    assert installed_mutations() <= set(EXPECTED_ROLES), sorted(
        installed_mutations() - set(EXPECTED_ROLES)
    )


def test_the_table_has_no_mutation_that_the_expected_roles_do_not_list() -> None:
    assert set(table()) == set(EXPECTED_ROLES), sorted(
        set(table()) ^ set(EXPECTED_ROLES)
    )


# The role of each permission of Dagster, and where that comes from. A permission that is not in the page of Dagster+
# is "silent": the role is a choice, the most restrictive that fits, and it is not verified.
PERMISSION_ROLES = {
    # the page: "Launch, re-execute, terminate, and delete runs of jobs": Launcher and up
    "LAUNCH_PIPELINE_EXECUTION": "LAUNCHER",
    "LAUNCH_PIPELINE_REEXECUTION": "LAUNCHER",
    "TERMINATE_PIPELINE_EXECUTION": "LAUNCHER",
    "DELETE_PIPELINE_RUN": "LAUNCHER",
    # the changelog of Dagster 1.8.9: a Launcher cancels backfills
    "CANCEL_PARTITION_BACKFILL": "LAUNCHER",
    # the page: "Start and stop" (schedules, and a second row that links to sensors), "Wipe assets",
    # "Add dynamic partitions", "Reload code locations and workspaces": Editor and up
    "START_SCHEDULE": "EDITOR",
    "STOP_RUNNING_SCHEDULE": "EDITOR",
    "EDIT_SENSOR": "EDITOR",
    "WIPE_ASSETS": "EDITOR",
    "EDIT_DYNAMIC_PARTITIONS": "EDITOR",
    "RELOAD_REPOSITORY_LOCATION": "EDITOR",
    "RELOAD_WORKSPACE": "EDITOR",
    # silent in Dagster+, unverified: Editor
    "LAUNCH_PARTITION_BACKFILL": "EDITOR",
    "SCHEDULE_DRY_RUN": "EDITOR",
    "SENSOR_DRY_RUN": "EDITOR",
    "UPDATE_SENSOR_CURSOR": "EDITOR",
    "REPORT_RUNLESS_ASSET_EVENTS": "EDITOR",
    "TOGGLE_AUTO_MATERIALIZE": "EDITOR",
    "EDIT_CONCURRENCY_LIMIT": "EDITOR",
    # silent in Dagster+, unverified, and a feature that is only in Dagster+: Admin
    "EDIT_APP_MANAGED_COMPONENTS": "ADMIN",
    "REFRESH_COMPONENT_STATE": "ADMIN",
}
# A mutation that calls another one and has no check of its own asks for what the other asks for.
DELEGATES = {"launchMultipleRuns": "launchRun"}
# A mutation that asks for no permission at all (what the UI sends for every user): any user with a role.
NO_PERMISSION = {"logTelemetry", "setNuxSeen"}


def _permissions_asked_by_dagster() -> dict[str, set[str]]:
    """The permissions that the resolver of each mutation asks for, read from the source of the installed Dagster."""
    import inspect
    import re

    from dagster_graphql.schema.roots.mutation import GrapheneMutation

    asked: dict[str, set[str]] = {}
    for name, field in GrapheneMutation._meta.fields.items():
        source = inspect.getsource(inspect.unwrap(field.resolver))
        asked[name] = set(re.findall(r"Permissions\.([A-Z_]+)", source))
    return asked


def test_every_permission_of_dagster_has_a_role_here() -> None:
    from dagster._core.workspace.permissions import Permissions

    assert {p.name for p in Permissions} == set(PERMISSION_ROLES), (
        "Dagster has a permission that this test does not know: decide its role, and look in the page of Dagster+"
    )


def test_every_mutation_needs_the_highest_role_of_the_permissions_that_dagster_asks_for_it() -> (
    None
):
    order = ["VIEWER", "LAUNCHER", "EDITOR", "ADMIN"]
    asked = _permissions_asked_by_dagster()
    wrong: dict[str, tuple[str, str]] = {}
    for name in installed_mutations():
        source_name = DELEGATES.get(name, name)
        permissions = asked[source_name]
        assert permissions or name in NO_PERMISSION, (
            f"{name} asks for no permission and is not listed as one that does not"
        )
        role = max(
            (PERMISSION_ROLES[p] for p in permissions),
            key=order.index,
            default="VIEWER",
        )
        if lookup(name).role.name != role:
            wrong[name] = (lookup(name).role.name, role)

    assert wrong == {}, (
        f"(role in the table, role from the permissions of Dagster): {wrong}"
    )
