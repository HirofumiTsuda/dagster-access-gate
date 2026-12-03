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


def test_launching_and_terminating_need_launcher_and_a_reload_needs_admin() -> None:
    assert lookup("launchRun").role == Role.LAUNCHER
    assert lookup("terminateRun").role == Role.LAUNCHER
    assert lookup("reloadWorkspace").role == Role.ADMIN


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
