"""The way that Dagster reads a request is its code, and the gate has to read it the same way.

The corpus of S1 compares what the gate reads with what Dagster reads, for the installed version. This is the
second alarm: the source of `graphql_http_endpoint` is hashed, and a version that Dagster ships with a different
source (or a version that nobody has looked at) fails until someone has read the difference and recorded it in
`dagster_endpoint_hashes.json`.
"""

import hashlib
import inspect
import json
import re
import tomllib
from importlib.metadata import version
from pathlib import Path

import pytest
from dagster_webserver.graphql import GraphQLServer

HERE = Path(__file__).parent
RECORDS = HERE / "dagster_endpoint_hashes.json"
PYPROJECT = HERE.parent / "pyproject.toml"

HOW_TO_RECORD = (
    "Read what changed in `GraphQLServer.graphql_http_endpoint` since the version that is recorded, "
    "run the corpus (tests/test_reading_matches_dagster.py), and then add this version to "
    "tests/dagster_endpoint_hashes.json with the hash below."
)


def endpoint_hash(function: object = GraphQLServer.graphql_http_endpoint) -> str:
    return hashlib.sha256(inspect.getsource(function).encode()).hexdigest()  # type: ignore[arg-type]


def records() -> dict[str, dict[str, str]]:
    return json.loads(RECORDS.read_text())


def oldest_supported() -> str:
    dependencies = tomllib.loads(PYPROJECT.read_text())["dependency-groups"]["dagster"]
    [bound] = [d for d in dependencies if re.match(r"dagster>=", d)]
    return bound.removeprefix("dagster>=")


def test_the_installed_dagster_has_the_endpoint_that_was_recorded_for_its_version() -> (
    None
):
    installed = version("dagster")

    assert installed in records(), (
        f"Dagster {installed} has not been looked at. {HOW_TO_RECORD} Hash: {endpoint_hash()}"
    )
    assert endpoint_hash() == records()[installed]["sha256"], (
        f"graphql_http_endpoint of Dagster {installed} is not the one that was recorded. "
        f"{HOW_TO_RECORD} Hash: {endpoint_hash()}"
    )


def test_the_hash_is_of_the_source_of_the_function_and_so_changes_with_it() -> None:
    def one() -> int:
        return 1

    def two() -> int:
        return 2

    assert endpoint_hash(one) != endpoint_hash(two)
    assert endpoint_hash(one) == endpoint_hash(one)
    assert re.fullmatch(r"[0-9a-f]{64}", endpoint_hash())


def test_every_record_says_which_hash_and_when_it_was_looked_at() -> None:
    for recorded, record in records().items():
        assert re.fullmatch(r"\d+\.\d+\.\d+", recorded), recorded
        assert re.fullmatch(r"[0-9a-f]{64}", record["sha256"]), recorded
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", record["checked"]), recorded


def test_the_oldest_supported_dagster_is_recorded() -> None:
    # Raising or lowering the bound of the dagster group changes what is supported: that has to be a decision
    # that is looked at, and the oldest version is one that the schedule installs.
    assert oldest_supported() in records(), (
        f"pyproject.toml supports Dagster {oldest_supported()}, which has no record"
    )


@pytest.mark.parametrize("recorded", sorted(records()))
def test_a_recorded_version_is_not_older_than_the_oldest_supported(
    recorded: str,
) -> None:
    def key(v: str) -> tuple[int, ...]:
        return tuple(int(p) for p in v.split("."))

    assert key(recorded) >= key(oldest_supported()), (
        f"{recorded} is recorded but is below the bound of pyproject.toml; drop it, or the bound is wrong"
    )
