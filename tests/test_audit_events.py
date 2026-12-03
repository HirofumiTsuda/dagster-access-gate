import json
from datetime import UTC, datetime
from urllib.parse import quote

import pytest
from audit_helpers import JSON_HEADERS, KILL, LAUNCH, case
from oracle import make_request

from dagster_access_gate.events import events_for
from dagster_access_gate.mutations import Category
from dagster_access_gate.reading import Reason
from dagster_access_gate.record import AuditEvent, EventType, Outcome

NOW = datetime(2026, 12, 3, 10, 0, tzinfo=UTC)


async def events(
    spec: dict, status: int | None = 200, request_id: str = "req-1"
) -> list[AuditEvent]:
    return await events_for(
        make_request(spec), request_id=request_id, status=status, time=NOW
    )


def gql(query: str, **extra: object) -> dict:
    return case(headers=JSON_HEADERS, body=json.dumps({"query": query, **extra}))


async def test_a_mutation_is_one_event_with_its_name_category_and_the_status() -> None:
    [e] = await events(gql(f"mutation {{ {KILL} }}"), status=200)

    assert e.event_type is EventType.MUTATION
    assert (e.operation, e.category, e.index) == ("terminateRun", Category.TERMINATE, 0)
    assert (e.method, e.path, e.http_status, e.request_id, e.time) == (
        "POST",
        "/graphql",
        200,
        "req-1",
        NOW,
    )
    assert e.outcome is Outcome.UNKNOWN, "the answer is not read yet"
    assert e.sub is None and e.email is None, "no identity yet"


async def test_two_mutations_are_two_events_in_order_with_the_same_request_id() -> None:
    found = await events(gql(f"mutation {{ {KILL} {LAUNCH} }}"))

    assert [(e.index, e.operation, e.category) for e in found] == [
        (0, "terminateRun", Category.TERMINATE),
        (1, "launchRun", Category.LAUNCH),
    ]
    assert {e.request_id for e in found} == {"req-1"}


async def test_the_alias_and_the_operation_name_are_kept() -> None:
    [e] = await events(gql(f"mutation Stop {{ halt: {KILL} }}", operationName="Stop"))

    assert (e.alias, e.operation_name, e.operation) == ("halt", "Stop", "terminateRun")


async def test_a_mutation_behind_a_fragment_is_found() -> None:
    [e] = await events(gql(f"mutation {{ ...F }} fragment F on Mutation {{ {KILL} }}"))

    assert e.operation == "terminateRun"


async def test_a_mutation_that_the_table_does_not_know_is_category_other() -> None:
    [e] = await events(gql("mutation { aBrandNewMutation { __typename } }"))

    assert (e.operation, e.category) == ("aBrandNewMutation", Category.OTHER)


async def test_a_read_only_query_leaves_no_event() -> None:
    assert await events(gql("{ version }")) == []


async def test_the_operation_name_chooses_which_operation_is_recorded() -> None:
    query = f"query Q {{ version }} mutation M {{ {KILL} }}"

    assert await events(gql(query, operationName="Q")) == []
    assert len(await events(gql(query, operationName="M"))) == 1


@pytest.mark.parametrize(
    "spec",
    [
        case("GET", f"/graphql?query={quote('mutation { ' + KILL + ' }')}"),
        case(
            "POST",
            f"/graphql?query={quote('mutation { ' + KILL + ' }')}",
            {"Content-Type": "text/plain"},
        ),
        case(
            "POST",
            "/graphql",
            {"Content-Type": "application/graphql"},
            f"mutation {{ {KILL} }}",
        ),
    ],
    ids=[
        "get-in-the-url",
        "post-text-plain-query-in-the-url",
        "post-application-graphql",
    ],
)
async def test_a_mutation_is_recorded_wherever_the_server_reads_it_from(
    spec: dict,
) -> None:
    [e] = await events(spec)

    assert e.operation == "terminateRun"


@pytest.mark.parametrize(
    ("spec", "reason"),
    [
        (gql("mutation {"), Reason.SYNTAX_ERROR),
        (case(headers=JSON_HEADERS, body="{"), Reason.INVALID_JSON),
        (case(headers=JSON_HEADERS, body="{}"), Reason.NO_QUERY),
        (case(headers=JSON_HEADERS, body="[1]"), Reason.BODY_NOT_AN_OBJECT),
        (gql("mutation { ...Missing }"), Reason.UNDEFINED_FRAGMENT),
        (
            gql(f"mutation M {{ {KILL} }}", operationName="Other"),
            Reason.UNKNOWN_OPERATION,
        ),
        (gql("x", variables="{not json"), Reason.MALFORMED_VARIABLES),
        (case("PUT", "/graphql"), Reason.METHOD_NOT_ALLOWED),
    ],
)
async def test_a_request_that_cannot_be_read_is_an_unreadable_event_with_its_reason(
    spec: dict, reason: Reason
) -> None:
    [e] = await events(spec, status=400)

    assert e.event_type is EventType.UNREADABLE
    assert e.reason == reason.value
    assert (e.method, e.http_status, e.operation) == (spec["method"], 400, None)


async def test_a_graphiql_page_view_leaves_no_event() -> None:
    assert await events(case("GET", "/graphql", {"Accept": "text/html"})) == []


@pytest.mark.parametrize(
    "path",
    ["/", "/server_info", "/runs", "/_next/static/chunks/main.js", "/dagit_info"],
)
async def test_a_request_that_is_not_graphql_leaves_no_event(path: str) -> None:
    assert await events(case("GET", path)) == []
    assert await events(case("POST", path, body="x")) == []


@pytest.mark.parametrize(
    ("path", "operation"),
    [
        (
            "/report_asset_materialization/my/asset",
            "/report_asset_materialization/{asset_key}",
        ),
        ("/report_asset_check/a", "/report_asset_check/{asset_key}"),
        ("/report_asset_observation/a/b/c", "/report_asset_observation/{asset_key}"),
    ],
)
async def test_each_rest_post_that_reports_an_asset_event_is_recorded(
    path: str, operation: str
) -> None:
    [e] = await events(case("POST", path, body="{}"))

    assert e.event_type is EventType.REST_POST
    assert (e.operation, e.path, e.category) == (operation, path, Category.ASSET)


async def test_a_get_to_a_report_route_is_not_an_action() -> None:
    assert await events(case("GET", "/report_asset_materialization/a")) == []


async def test_a_path_prefix_does_not_hide_a_mutation_or_a_report() -> None:
    [m] = await events(gql(f"mutation {{ {KILL} }}") | {"target": "/dagster/graphql"})
    [r] = await events(case("POST", "/dagster/report_asset_check/a", body="{}"))

    assert (m.operation, r.event_type) == ("terminateRun", EventType.REST_POST)


async def test_the_client_address_and_the_forwarded_header_are_recorded_as_they_came() -> (
    None
):
    spec = gql(f"mutation {{ {KILL} }}")
    spec["headers"] = JSON_HEADERS | {"X-Forwarded-For": "203.0.113.7, 10.0.0.1"}
    request = make_request(spec)
    request.scope["client"] = ("10.1.2.3", 5555)

    [e] = await events_for(request, request_id="r", status=200, time=NOW)

    assert (e.peer_ip, e.forwarded_for) == ("10.1.2.3", "203.0.113.7, 10.0.0.1")


async def test_no_client_and_no_header_are_none() -> None:
    [e] = await events(gql(f"mutation {{ {KILL} }}"))

    assert (e.peer_ip, e.forwarded_for) == (None, None)


async def test_a_target_with_bytes_that_are_not_ascii_is_an_unreadable_event() -> None:
    spec = case("GET", "/graphql")
    request = make_request(spec)
    request.scope["query_string"] = b"query=\xff"

    [e] = await events_for(request, request_id="r", status=400, time=NOW)

    assert e.event_type is EventType.UNREADABLE
    assert e.reason == "non_ascii_target"


async def test_a_status_of_none_is_kept_for_a_request_that_got_no_answer() -> None:
    [e] = await events(gql(f"mutation {{ {KILL} }}"), status=None)

    assert e.http_status is None


async def test_the_targets_of_a_mutation_are_in_its_event() -> None:
    [e] = await events(gql('mutation { terminateRun(runId: "abc") { __typename } }'))

    assert e.targets == ("run:abc",)


async def test_the_targets_can_come_from_the_variables_of_the_request() -> None:
    spec = gql(
        "mutation Stop($id: String!) { terminateRun(runId: $id) { __typename } }",
        variables={"id": "from-vars"},
    )

    [e] = await events(spec)

    assert e.targets == ("run:from-vars",)


async def test_the_variables_may_be_given_as_a_json_string() -> None:
    spec = gql(
        "mutation Stop($id: String!) { terminateRun(runId: $id) { __typename } }",
        variables='{"id": "as-text"}',
    )

    [e] = await events(spec)

    assert e.targets == ("run:as-text",)


async def test_each_mutation_of_a_request_has_its_own_targets() -> None:
    found = await events(
        gql(
            'mutation { a: terminateRun(runId: "1") { __typename } b: deleteRun(runId: "2") { __typename } }'
        )
    )

    assert [e.targets for e in found] == [("run:1",), ("run:2",)]


async def test_a_change_that_is_not_a_target_is_the_detail_of_the_event() -> None:
    [e] = await events(gql("mutation { setAutoMaterializePaused(paused: true) }"))

    assert (e.targets, e.detail) == ((), "paused=true")


async def test_the_written_line_holds_the_targets_as_an_array_and_never_the_variables() -> (
    None
):
    spec = gql(
        "mutation Stop($id: String!) { terminateRun(runId: $id) { __typename } }",
        variables={"id": "abc", "password": "hunter2"},
    )

    [e] = await events(spec)
    line = e.to_line()

    assert json.loads(line)["targets"] == ["run:abc"]
    assert "hunter2" not in line


LAUNCH_QUERY = (
    "mutation L($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename } }"
)
LAUNCH_VARIABLES = {
    "p": {
        "selector": {
            "jobName": "daily",
            "repositoryName": "etl",
            "repositoryLocationName": "prod",
        },
        "runConfigData": {"resources": {"db": {"config": {"host": "db.internal"}}}},
    }
}


async def events_with(spec: dict, record_run_config: bool) -> list[AuditEvent]:
    return await events_for(
        make_request(spec),
        request_id="r",
        status=200,
        time=NOW,
        record_run_config=record_run_config,
    )


async def test_the_run_config_of_a_launch_is_in_its_event_by_default() -> None:
    [e] = await events(gql(LAUNCH_QUERY, variables=LAUNCH_VARIABLES))

    assert json.loads(e.run_config or "null") == LAUNCH_VARIABLES["p"]["runConfigData"]
    assert e.targets == ("job:prod/etl/daily",)


async def test_the_run_config_is_left_out_when_the_setting_says_so() -> None:
    [e] = await events_with(
        gql(LAUNCH_QUERY, variables=LAUNCH_VARIABLES), record_run_config=False
    )

    assert e.run_config is None
    assert e.targets == ("job:prod/etl/daily",), "only the run config is left out"


async def test_a_mutation_that_is_not_a_launch_has_no_run_config() -> None:
    [e] = await events(gql('mutation { terminateRun(runId: "abc") { __typename } }'))

    assert e.run_config is None


async def test_a_big_run_config_is_cut_in_the_line_and_kept_whole_in_overflow_lines() -> (
    None
):
    big = {"resources": {"db": {"config": {"blob": "x" * 30000}}}}
    variables = {"p": LAUNCH_VARIABLES["p"] | {"runConfigData": big}}

    [e] = await events(gql(LAUNCH_QUERY, variables=variables))

    assert "run_config" in json.loads(e.to_line())["truncated"]
    overflow = [json.loads(x) for x in e.overflow_lines()]
    assert "".join(
        p["chunk"]
        for p in sorted(overflow, key=lambda p: p["part"])
        if p["field"] == "run_config"
    )
