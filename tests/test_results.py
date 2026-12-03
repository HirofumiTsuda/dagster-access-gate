import pytest

from dagster_access_gate.analysis import RootField
from dagster_access_gate.record import Outcome
from dagster_access_gate.results import Result, classify, read_results


def one(name: str, alias: str | None, body: object) -> Result:
    [result] = read_results(body, [RootField(name, alias)])
    return result


def launched(run_id: str = "r1") -> dict:
    return {
        "__typename": "LaunchRunSuccess",
        "run": {"__typename": "Run", "id": run_id, "runId": run_id},
    }


def test_a_launch_that_worked_has_its_type_its_outcome_and_the_run_id() -> None:
    result = one("launchRun", None, {"data": {"launchRun": launched("run-1")}})

    assert result == Result(Outcome.SUCCESS, "LaunchRunSuccess", None, ("run-1",), ())


def test_an_error_type_is_an_error_with_its_message() -> None:
    body = {
        "data": {
            "terminateRun": {
                "__typename": "RunNotFoundError",
                "message": "no such run: x",
            }
        }
    }

    result = one("terminateRun", None, body)

    assert (result.outcome, result.result_type, result.error_message) == (
        Outcome.ERROR,
        "RunNotFoundError",
        "no such run: x",
    )
    assert result.run_ids == ()


def test_a_python_error_is_an_error() -> None:
    body = {
        "data": {
            "launchRun": {
                "__typename": "PythonError",
                "message": "boom",
                "stack": ["secret frame"],
            }
        }
    }

    result = one("launchRun", None, body)

    assert (result.outcome, result.error_message) == (Outcome.ERROR, "boom")


def test_the_result_is_looked_up_by_the_alias_the_query_used() -> None:
    body = {"data": {"halt": launched("by-alias")}}

    assert one("terminateRun", "halt", body).run_ids == ("by-alias",)
    assert one("terminateRun", None, body).outcome is Outcome.UNKNOWN, (
        "the name is not the key when there is an alias"
    )


def test_two_mutations_in_one_request_are_tied_to_their_own_results() -> None:
    body = {"data": {"a": launched("run-a"), "b": launched("run-b")}}

    first, second = read_results(
        body, [RootField("launchRun", "a"), RootField("launchRun", "b")]
    )

    assert (first.run_ids, second.run_ids) == (("run-a",), ("run-b",))


def test_the_same_mutation_twice_with_no_alias_cannot_happen_but_two_aliases_can() -> (
    None
):
    body = {
        "data": {
            "x": launched("one"),
            "y": {"__typename": "RunNotFoundError", "message": "m"},
        }
    }

    first, second = read_results(
        body, [RootField("terminateRun", "x"), RootField("terminateRun", "y")]
    )

    assert (first.outcome, second.outcome) == (Outcome.SUCCESS, Outcome.ERROR)


def test_a_partial_failure_is_tied_to_the_mutation_whose_path_it_names() -> None:
    body = {
        "data": {"a": launched("run-a"), "b": None},
        "errors": [{"message": "b failed: disk full", "path": ["b"]}],
    }

    first, second = read_results(
        body, [RootField("launchRun", "a"), RootField("launchRun", "b")]
    )

    assert (first.outcome, first.run_ids, first.error_message) == (
        Outcome.SUCCESS,
        ("run-a",),
        None,
    )
    assert (second.outcome, second.run_ids, second.error_message) == (
        Outcome.ERROR,
        (),
        "b failed: disk full",
    )


def test_an_error_without_a_path_applies_to_every_mutation_of_the_request() -> None:
    body = {
        "data": None,
        "errors": [{"message": "Cannot query field 'x' on type 'Mutation'."}],
    }

    first, second = read_results(
        body, [RootField("launchRun", "a"), RootField("deleteRun", "b")]
    )

    assert (first.outcome, second.outcome) == (Outcome.ERROR, Outcome.ERROR)
    assert first.error_message == "Cannot query field 'x' on type 'Mutation'."


def test_a_result_that_is_null_with_no_error_is_unknown() -> None:
    assert (
        one("launchRun", None, {"data": {"launchRun": None}}).outcome is Outcome.UNKNOWN
    )


def test_a_result_that_is_missing_is_unknown() -> None:
    assert one("launchRun", None, {"data": {}}).outcome is Outcome.UNKNOWN


@pytest.mark.parametrize("value", [True, False])
def test_a_mutation_that_answers_with_a_boolean_worked(value: bool) -> None:
    result = one(
        "setAutoMaterializePaused", None, {"data": {"setAutoMaterializePaused": value}}
    )

    assert (result.outcome, result.result_type) == (Outcome.SUCCESS, None)


def test_an_object_that_says_nothing_of_its_type_and_has_no_id_is_unknown() -> None:
    assert (
        one("launchRun", None, {"data": {"launchRun": {}}}).outcome is Outcome.UNKNOWN
    )


def test_an_object_with_no_type_but_with_a_run_id_worked() -> None:
    result = one("launchRun", None, {"data": {"launchRun": {"run": {"runId": "r9"}}}})

    assert (result.outcome, result.run_ids) == (Outcome.SUCCESS, ("r9",))


def test_several_runs_are_kept_in_order_and_once_each() -> None:
    body = {
        "data": {
            "launchMultipleRuns": {
                "__typename": "LaunchMultipleRunsResult",
                "launchMultipleRunsResult": [
                    launched("a"),
                    launched("b"),
                    launched("a"),
                ],
            }
        }
    }

    assert one("launchMultipleRuns", None, body).run_ids == ("a", "b")


def test_a_backfill_id_is_kept_apart_from_the_run_ids() -> None:
    body = {
        "data": {
            "launchPartitionBackfill": {
                "__typename": "LaunchBackfillSuccess",
                "backfillId": "bf-1",
            }
        }
    }

    result = one("launchPartitionBackfill", None, body)

    assert (result.outcome, result.backfill_ids, result.run_ids) == (
        Outcome.SUCCESS,
        ("bf-1",),
        (),
    )


def test_only_the_ids_are_taken_from_a_result_and_never_other_fields() -> None:
    body = {
        "data": {
            "launchRun": launched("r1")
            | {"password": "hunter2", "config": {"runId": "not-a-run"}}
        }
    }

    result = one("launchRun", None, body)

    assert "hunter2" not in repr(result)
    assert result.run_ids == ("r1", "not-a-run"), (
        "a runId anywhere in the result counts: it is what the server says"
    )


@pytest.mark.parametrize("bad", [5, None, ["a"], {"a": 1}, "", True])
def test_an_id_that_is_not_a_non_empty_string_is_ignored(bad: object) -> None:
    body = {
        "data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": bad}}}
    }

    assert one("launchRun", None, body).run_ids == ()


def test_a_message_that_is_not_a_string_is_ignored() -> None:
    body = {"data": {"launchRun": {"__typename": "PythonError", "message": {"a": 1}}}}

    result = one("launchRun", None, body)

    assert (result.outcome, result.error_message) == (Outcome.ERROR, None)


def test_the_message_of_the_result_wins_over_the_one_of_the_errors_list() -> None:
    body = {
        "data": {
            "launchRun": {"__typename": "PythonError", "message": "from the result"}
        },
        "errors": [{"message": "from the list", "path": ["launchRun"]}],
    }

    assert one("launchRun", None, body).error_message == "from the result"


@pytest.mark.parametrize(
    "body",
    [
        None,
        [],
        "text",
        5,
        {"data": []},
        {"data": "x"},
        {"errors": "x"},
        {"data": {"launchRun": []}},
    ],
)
def test_a_body_that_is_not_what_graphql_answers_is_unknown_and_does_not_break(
    body: object,
) -> None:
    result = one("launchRun", None, body)

    assert result.outcome is Outcome.UNKNOWN


def test_a_response_nested_very_deep_does_not_break_the_reader() -> None:
    deep: dict = {"runId": "deep"}
    for _ in range(5000):
        deep = {"x": deep}

    result = one(
        "launchRun",
        None,
        {"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": deep}}},
    )

    assert result.outcome is Outcome.SUCCESS
    assert result.run_ids == (), "an id deeper than the reader looks is not taken"


def test_a_response_with_a_huge_list_of_runs_is_cut() -> None:
    runs = [{"runId": f"r{i}"} for i in range(5000)]
    body = {
        "data": {
            "launchMultipleRuns": {"__typename": "LaunchMultipleRunsResult", "x": runs}
        }
    }

    assert len(one("launchMultipleRuns", None, body).run_ids) == 1000


@pytest.mark.parametrize(
    "name",
    [
        "LaunchRunSuccess",
        "TerminateRunSuccess",
        "ScheduleStateResult",
        "LaunchMultipleRunsResult",
        "RefreshComponentStateAccepted",
    ],
)
def test_these_types_are_successes(name: str) -> None:
    assert classify(name) is Outcome.SUCCESS


@pytest.mark.parametrize(
    "name",
    [
        "PythonError",
        "RunNotFoundError",
        "UnauthorizedError",
        "TerminateRunFailure",
        "RunConfigValidationInvalid",
        "RepositoryLocationNotFound",
        "ReloadNotSupported",
        "RunConflict",
        "InvalidSubsetError",
    ],
)
def test_these_types_are_errors(name: str) -> None:
    assert classify(name) is Outcome.ERROR


@pytest.mark.parametrize(
    "name", ["Sensor", "Workspace", "DryRunInstigationTick", "SomethingNew"]
)
def test_a_type_that_says_nothing_either_way_is_known_to_have_worked_only_if_listed(
    name: str,
) -> None:
    expected = (
        Outcome.SUCCESS
        if name in {"Sensor", "Workspace", "DryRunInstigationTick"}
        else Outcome.UNKNOWN
    )
    assert classify(name) is expected


def test_an_error_about_one_mutation_is_not_taken_for_an_error_of_another() -> None:
    body = {
        "data": {"a": None, "b": None},
        "errors": [{"message": "b failed", "path": ["b"]}],
    }

    first, second = read_results(
        body, [RootField("launchRun", "a"), RootField("launchRun", "b")]
    )

    assert first.outcome is Outcome.UNKNOWN and first.error_message is None
    assert (second.outcome, second.error_message) == (Outcome.ERROR, "b failed")


def test_the_message_of_the_error_of_another_mutation_does_not_leak_into_an_error_result() -> (
    None
):
    body = {
        "data": {"a": {"__typename": "PythonError"}, "b": None},
        "errors": [{"message": "b failed", "path": ["b"]}],
    }

    first, second = read_results(
        body, [RootField("launchRun", "a"), RootField("launchRun", "b")]
    )

    assert (first.outcome, first.error_message) == (Outcome.ERROR, None)
    assert second.error_message == "b failed"
