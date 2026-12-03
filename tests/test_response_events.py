import json
from datetime import UTC, datetime

import pytest
from audit_helpers import JSON_HEADERS, KILL, case
from oracle import make_request

from dagster_access_gate.events import (
    ResponseBody,
    ResponseReason,
    complete_events,
    plan_events,
)
from dagster_access_gate.record import AuditEvent, EventType, Outcome

NOW = datetime(2026, 12, 3, 10, 0, tzinfo=UTC)


def gql(query: str, **extra: object) -> dict:
    return case(headers=JSON_HEADERS, body=json.dumps({"query": query, **extra}))


async def completed(
    spec: dict, response: ResponseBody, **kwargs: object
) -> list[AuditEvent]:
    plan = await plan_events(make_request(spec), request_id="r", time=NOW, **kwargs)  # type: ignore[arg-type]
    return complete_events(plan, response)


def answer(data: object, status: int = 200, errors: object = None) -> ResponseBody:
    body: dict = {"data": data}
    if errors is not None:
        body["errors"] = errors
    return ResponseBody(status, json.dumps(body).encode())


def launched(run_id: str) -> dict:
    return {"__typename": "LaunchRunSuccess", "run": {"runId": run_id}}


LAUNCH = 'mutation { launchRun(executionParams: {selector: {jobName: "j", repositoryName: "r", repositoryLocationName: "l"}}) { __typename } }'


async def test_the_plan_says_whether_the_response_is_worth_reading() -> None:
    mutation = await plan_events(make_request(gql(LAUNCH)), request_id="r", time=NOW)
    query = await plan_events(
        make_request(gql("{ version }")), request_id="r", time=NOW
    )
    unreadable = await plan_events(
        make_request(gql("mutation {")), request_id="r", time=NOW
    )

    assert (mutation.read_response, query.read_response, unreadable.read_response) == (
        True,
        False,
        False,
    )


async def test_a_launch_gets_its_outcome_its_type_and_its_run_in_the_targets() -> None:
    [e] = await completed(gql(LAUNCH), answer({"launchRun": launched("run-1")}))

    assert (e.outcome, e.result_type, e.http_status) == (
        Outcome.SUCCESS,
        "LaunchRunSuccess",
        200,
    )
    assert e.targets == ("job:l/r/j", "run:run-1")
    assert e.reason is None


async def test_a_run_that_is_already_a_target_is_not_added_twice() -> None:
    spec = gql(f"mutation {{ {KILL} }}")

    [e] = await completed(
        spec,
        answer(
            {
                "terminateRun": {
                    "__typename": "TerminateRunSuccess",
                    "run": {"runId": "x"},
                }
            }
        ),
    )

    assert e.targets == ("run:x",)


async def test_a_backfill_id_becomes_a_backfill_target() -> None:
    query = "mutation { launchPartitionBackfill(backfillParams: {}) { __typename } }"
    body = {
        "launchPartitionBackfill": {
            "__typename": "LaunchBackfillSuccess",
            "backfillId": "bf-1",
        }
    }

    [e] = await completed(gql(query), answer(body))

    assert "backfill:bf-1" in e.targets


async def test_an_error_result_is_an_error_with_its_message() -> None:
    body = {
        "terminateRun": {"__typename": "RunNotFoundError", "message": "no such run"}
    }

    [e] = await completed(gql(f"mutation {{ {KILL} }}"), answer(body))

    assert (e.outcome, e.result_type, e.error_message) == (
        Outcome.ERROR,
        "RunNotFoundError",
        "no such run",
    )


async def test_each_mutation_of_a_request_gets_its_own_result() -> None:
    query = (
        f"mutation {{ a: launchRun(executionParams: {{}}) {{ __typename }} b: {KILL} }}"
    )
    body = {
        "a": launched("run-a"),
        "b": {"__typename": "RunNotFoundError", "message": "gone"},
    }

    first, second = await completed(gql(query), answer(body))

    assert (first.outcome, first.targets) == (Outcome.SUCCESS, ("run:run-a",))
    assert (second.outcome, second.error_message, second.targets) == (
        Outcome.ERROR,
        "gone",
        ("run:x",),
    )


async def test_a_partial_failure_is_tied_to_the_right_mutation() -> None:
    query = "mutation { a: launchRun(executionParams: {}) { __typename } b: launchRun(executionParams: {}) { __typename } }"
    response = answer(
        {"a": launched("run-a"), "b": None},
        errors=[{"message": "b failed", "path": ["b"]}],
    )

    first, second = await completed(gql(query), response)

    assert (first.outcome, first.targets) == (Outcome.SUCCESS, ("run:run-a",))
    assert (second.outcome, second.error_message, second.targets) == (
        Outcome.ERROR,
        "b failed",
        (),
    )


async def test_the_status_is_kept_when_the_answer_is_an_error_status() -> None:
    [e] = await completed(
        gql(f"mutation {{ {KILL} }}"),
        ResponseBody(500, b"Internal Server Error", ResponseReason.NOT_JSON),
    )

    assert (e.http_status, e.outcome, e.reason) == (
        500,
        Outcome.UNKNOWN,
        "response_not_json",
    )


@pytest.mark.parametrize(
    ("response", "reason"),
    [
        (ResponseBody(200, None, ResponseReason.TOO_LARGE), "response_too_large"),
        (ResponseBody(200, None, ResponseReason.COMPRESSED), "response_compressed"),
        (ResponseBody(502, None, ResponseReason.NO_RESPONSE), "no_response"),
        (ResponseBody(200, b"not json at all"), "response_not_json"),
        (ResponseBody(200, b"\xff\xfe"), "response_not_json"),
    ],
)
async def test_an_answer_that_was_not_read_leaves_the_outcome_unknown_and_says_why(
    response: ResponseBody, reason: str
) -> None:
    [e] = await completed(gql(LAUNCH), response)

    assert (e.outcome, e.result_type, e.reason) == (Outcome.UNKNOWN, None, reason)
    assert e.targets == ("job:l/r/j",), "what was asked for is still there"
    assert e.http_status == response.status


async def test_a_response_that_cannot_be_read_does_not_touch_the_rest_of_the_event() -> (
    None
):
    [e] = await completed(
        gql(LAUNCH), ResponseBody(200, None, ResponseReason.TOO_LARGE)
    )

    assert (e.operation, e.category, e.index) == ("launchRun", e.category, 0)


@pytest.mark.parametrize(
    ("status", "outcome"),
    [
        (200, Outcome.SUCCESS),
        (204, Outcome.SUCCESS),
        (400, Outcome.ERROR),
        (404, Outcome.ERROR),
        (500, Outcome.ERROR),
    ],
)
async def test_a_rest_post_is_a_success_or_an_error_by_its_status(
    status: int, outcome: Outcome
) -> None:
    [e] = await completed(
        case("POST", "/report_asset_materialization/a/b", body="{}"),
        ResponseBody(status, b"{}"),
    )

    assert (e.event_type, e.outcome, e.http_status) == (
        EventType.REST_POST,
        outcome,
        status,
    )


async def test_a_rest_post_that_got_no_answer_is_unknown() -> None:
    [e] = await completed(
        case("POST", "/report_asset_check/a", body="{}"),
        ResponseBody(502, None, ResponseReason.NO_RESPONSE),
    )

    assert (e.outcome, e.http_status) == (Outcome.UNKNOWN, 502)


async def test_the_error_of_a_rest_post_is_kept_when_the_answer_has_one() -> None:
    body = json.dumps({"error": "asset key is not valid"}).encode()

    [e] = await completed(
        case("POST", "/report_asset_materialization/a", body="{}"),
        ResponseBody(400, body),
    )

    assert (e.outcome, e.error_message) == (Outcome.ERROR, "asset key is not valid")


async def test_an_unreadable_request_only_gets_its_status() -> None:
    [e] = await completed(gql("mutation {"), ResponseBody(400, b"x"))

    assert (e.event_type, e.reason, e.http_status, e.outcome) == (
        EventType.UNREADABLE,
        "syntax_error",
        400,
        None,
    )


async def test_the_run_config_and_the_detail_survive_the_completion() -> None:
    query = "mutation L($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename } }"
    spec = gql(
        query,
        variables={
            "p": {
                "selector": {
                    "jobName": "j",
                    "repositoryName": "r",
                    "repositoryLocationName": "l",
                },
                "runConfigData": {"a": 1},
            }
        },
    )

    [e] = await completed(spec, answer({"launchRun": launched("r1")}))

    assert e.run_config == '{"a":1}'
    assert e.targets == ("job:l/r/j", "run:r1")


async def test_the_outcome_of_a_boolean_mutation_is_a_success() -> None:
    [e] = await completed(
        gql("mutation { setAutoMaterializePaused(paused: true) }"),
        answer({"setAutoMaterializePaused": True}),
    )

    assert (e.outcome, e.detail) == (Outcome.SUCCESS, "paused=true")
