import json
from importlib import resources

import pytest
from dagster_graphql.schema import create_schema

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
        assert set(entry) == {"category", "role"}, name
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
