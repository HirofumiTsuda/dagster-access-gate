import json
from collections.abc import Iterator

import httpx
import pytest
from audit_helpers import ListAuditLog
from authn_helpers import ALLOW_ALL
from fake_upstream import serve, unused_url
from starlette.applications import Starlette

from dagster_access_gate import http_forward, proxy
from dagster_access_gate.policy import Policy
from dagster_access_gate.proxy import create_app
from dagster_access_gate.record import EventType, Outcome

JSON = {"Content-Type": "application/json"}
LAUNCH_QUERY = (
    'mutation { launchRun(executionParams: {selector: {jobName: "daily", repositoryName: "etl", '
    'repositoryLocationName: "prod"}}) { __typename } }'
)
LAUNCH = json.dumps({"query": LAUNCH_QUERY})
LAUNCHED = {
    "data": {
        "launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "run-42"}}
    }
}


@pytest.fixture(scope="module")
def upstream_url() -> Iterator[str]:
    with serve() as url:
        yield url


def gate(app: Starlette) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gate"
    )


def scripted(**headers: str) -> dict[str, str]:
    return JSON | {f"X-Fake-{k.replace('_', '-')}": v for k, v in headers.items()}


async def direct(
    upstream_url: str, path: str, content: str, headers: dict[str, str]
) -> httpx.Response:
    async with httpx.AsyncClient(base_url=upstream_url) as client:
        return await client.post(path, content=content, headers=headers)


async def test_the_answer_to_a_launch_is_passed_on_unchanged_and_read_for_the_run_id(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    headers = scripted(body=json.dumps(LAUNCHED))
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        response = await client.post("/graphql", content=LAUNCH, headers=headers)

    expected = await direct(upstream_url, "/graphql", LAUNCH, headers)
    assert (response.status_code, response.content) == (200, expected.content)
    [e] = audit.events
    assert (e.outcome, e.result_type) == (Outcome.SUCCESS, "LaunchRunSuccess")
    assert e.targets == ("job:prod/etl/daily", "run:run-42")


async def test_the_headers_of_the_answer_survive_the_reading_several_set_cookie_included(
    upstream_url: str,
) -> None:
    async with gate(
        create_app(upstream_url, audit=ListAuditLog(), authenticator=ALLOW_ALL)
    ) as client:
        response = await client.post(
            "/graphql", content=LAUNCH, headers=scripted(cookies="1")
        )

    assert response.headers.get_list("set-cookie") == ["a=1", "b=2"]
    assert response.headers["content-type"].startswith("application/json")


async def test_an_answer_over_the_limit_is_passed_on_whole_and_recorded_as_too_large(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    headers = scripted(body=json.dumps(LAUNCHED), pad="5000")
    async with gate(
        create_app(
            upstream_url,
            audit=audit,
            policy=Policy(max_response=500),
            authenticator=ALLOW_ALL,
        )
    ) as client:
        response = await client.post("/graphql", content=LAUNCH, headers=headers)

    expected = await direct(upstream_url, "/graphql", LAUNCH, headers)
    assert response.content == expected.content and len(response.content) > 5000
    [e] = audit.events
    assert (e.outcome, e.reason) == (Outcome.UNKNOWN, "response_too_large")
    assert e.targets == ("job:prod/etl/daily",), "no run id: the answer was not read"


async def test_an_answer_with_no_length_that_grows_past_the_limit_is_passed_on_whole(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    headers = scripted(body=json.dumps(LAUNCHED), pad="20000", chunked="1")
    async with gate(
        create_app(
            upstream_url,
            audit=audit,
            policy=Policy(max_response=3000),
            authenticator=ALLOW_ALL,
        )
    ) as client:
        response = await client.post("/graphql", content=LAUNCH, headers=headers)

    expected = await direct(upstream_url, "/graphql", LAUNCH, headers)
    assert response.content == expected.content and len(response.content) > 20000
    assert audit.events[0].reason == "response_too_large"


async def test_an_answer_with_no_length_within_the_limit_is_read(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        response = await client.post(
            "/graphql",
            content=LAUNCH,
            headers=scripted(body=json.dumps(LAUNCHED), chunked="1"),
        )

    assert response.json() == LAUNCHED
    assert audit.events[0].targets[-1] == "run:run-42"


async def test_a_compressed_answer_is_passed_on_untouched_and_not_read(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        response = await client.post(
            "/graphql",
            content=LAUNCH,
            headers=scripted(body=json.dumps(LAUNCHED), gzip="1"),
        )

    assert response.headers["content-encoding"] == "gzip"
    assert response.json() == LAUNCHED, (
        "the client can still decode what the gate passed on"
    )
    [e] = audit.events
    assert (e.outcome, e.reason) == (Outcome.UNKNOWN, "response_compressed")


async def test_an_answer_that_is_not_json_is_passed_on_and_recorded_as_such(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        response = await client.post(
            "/graphql",
            content=LAUNCH,
            headers=scripted(raw="Internal Server Error", status="500"),
        )

    assert (response.status_code, response.text) == (500, "Internal Server Error")
    [e] = audit.events
    assert (e.http_status, e.outcome, e.reason) == (
        500,
        Outcome.UNKNOWN,
        "response_not_json",
    )


async def test_an_upstream_that_is_down_is_recorded_as_no_response() -> None:
    audit = ListAuditLog()
    async with gate(
        create_app(unused_url(), audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        response = await client.post("/graphql", content=LAUNCH, headers=JSON)

    assert response.status_code == 502
    [e] = audit.events
    assert (e.http_status, e.outcome, e.reason) == (502, Outcome.UNKNOWN, "no_response")


async def test_two_mutations_get_the_results_of_their_own_aliases(
    upstream_url: str,
) -> None:
    query = (
        'mutation { a: terminateRun(runId: "old") { __typename } '
        'b: launchRun(executionParams: {selector: {jobName: "j", repositoryName: "r", repositoryLocationName: "l"}}) { __typename } }'
    )
    answer = {
        "data": {
            "a": {"__typename": "RunNotFoundError", "message": "no such run"},
            "b": {"__typename": "LaunchRunSuccess", "run": {"runId": "new"}},
        }
    }
    audit = ListAuditLog()
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        await client.post(
            "/graphql",
            content=json.dumps({"query": query}),
            headers=scripted(body=json.dumps(answer)),
        )

    first, second = audit.events
    assert (first.outcome, first.error_message, first.targets) == (
        Outcome.ERROR,
        "no such run",
        ("run:old",),
    )
    assert (second.outcome, second.targets) == (
        Outcome.SUCCESS,
        ("job:l/r/j", "run:new"),
    )


async def test_a_read_only_query_is_not_buffered_and_leaves_no_event(
    upstream_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    called: list[int] = []
    original = http_forward.read_body

    async def spy(*args, **kwargs):  # type: ignore[no-untyped-def]
        called.append(1)
        return await original(*args, **kwargs)

    monkeypatch.setattr(http_forward, "read_body", spy)
    audit = ListAuditLog()
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        response = await client.post(
            "/graphql", content=json.dumps({"query": "{ version }"}), headers=JSON
        )

    assert response.status_code == 200
    assert (called, audit.events) == ([], [])


async def test_the_answer_to_a_rest_post_decides_its_outcome(upstream_url: str) -> None:
    audit = ListAuditLog()
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        ok = await client.post(
            "/report_asset_materialization/a/b", content="{}", headers=JSON
        )
        bad = await client.post(
            "/report_asset_materialization/a/b",
            content="{}",
            headers=scripted(
                body=json.dumps({"error": "asset key is not valid"}), status="400"
            ),
        )

    assert (ok.status_code, bad.status_code) == (200, 400)
    good_event, bad_event = audit.events
    assert (good_event.event_type, good_event.outcome) == (
        EventType.REST_POST,
        Outcome.SUCCESS,
    )
    assert (bad_event.outcome, bad_event.error_message) == (
        Outcome.ERROR,
        "asset key is not valid",
    )


async def test_a_failure_while_completing_does_not_stop_the_answer(
    upstream_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def boom(*_: object) -> None:
        raise RuntimeError("a bug in reading the answer")

    monkeypatch.setattr(proxy, "complete_events", boom)
    audit = ListAuditLog()
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        response = await client.post(
            "/graphql", content=LAUNCH, headers=scripted(body=json.dumps(LAUNCHED))
        )

    assert response.json() == LAUNCHED
    [e] = audit.events
    assert (e.operation, e.http_status, e.outcome) == (
        "launchRun",
        200,
        Outcome.UNKNOWN,
    )
    assert e.reason == "internal_error"
