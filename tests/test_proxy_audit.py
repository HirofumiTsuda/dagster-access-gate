import io
import json
import logging
from collections.abc import Iterator, MutableMapping
from typing import Any

import httpx
import pytest
from audit_helpers import KILL, ListAuditLog
from authn_helpers import ALLOW_ALL
from fake_upstream import serve, unused_url
from starlette.applications import Starlette

from dagster_access_gate import events as events_module
from dagster_access_gate.audit import StdoutAuditLog
from dagster_access_gate.policy import Policy
from dagster_access_gate.proxy import create_app
from dagster_access_gate.record import AuditEvent, EventType

MUTATION = json.dumps({"query": f"mutation {{ {KILL} }}"})
JSON = {"Content-Type": "application/json"}


@pytest.fixture(scope="module")
def upstream_url() -> Iterator[str]:
    with serve() as url:
        yield url


def gate(app: Starlette) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gate"
    )


async def test_a_mutation_through_the_gate_is_passed_on_unchanged_and_recorded(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        response = await client.post("/graphql", content=MUTATION, headers=JSON)

    assert (response.status_code, response.json()) == (200, {"data": {"ok": True}})
    [e] = audit.events
    assert (e.event_type, e.operation, e.http_status) == (
        EventType.MUTATION,
        "terminateRun",
        200,
    )


async def test_a_read_only_query_is_passed_on_and_not_recorded(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        response = await client.post(
            "/graphql", content=json.dumps({"query": "{ version }"}), headers=JSON
        )

    assert response.status_code == 200
    assert audit.events == []


async def test_a_mutation_is_recorded_even_when_the_upstream_is_down() -> None:
    audit = ListAuditLog()
    async with gate(
        create_app(unused_url(), audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        response = await client.post("/graphql", content=MUTATION, headers=JSON)

    assert response.status_code == 502
    [e] = audit.events
    assert (e.operation, e.http_status) == ("terminateRun", 502)


async def test_the_status_of_the_upstream_is_the_one_recorded(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        await client.post(
            "/report_asset_materialization/a/b", content="{}", headers=JSON
        )

    [e] = audit.events
    assert (e.event_type, e.http_status) == (EventType.REST_POST, 200)


async def test_reading_the_request_leaves_its_body_intact_for_the_upstream(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    body = json.dumps({"query": f"mutation {{ {KILL} }}", "variables": {"x": "あ"}})
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        response = await client.post("/echo/graphql", content=body, headers=JSON)

    assert bytes.fromhex(response.json()["body_hex"]) == body.encode()


async def test_a_target_that_is_not_ascii_is_refused_and_recorded(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    app = create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/graphql",
        "raw_path": b"/graphql",
        "query_string": b"q=\xff",
        "headers": [],
    }
    sent: list[MutableMapping[str, Any]] = []

    async def receive() -> MutableMapping[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: MutableMapping[str, Any]) -> None:
        sent.append(message)

    await app(scope, receive, send)

    assert sent[0]["status"] == 400
    [e] = audit.events
    assert (e.event_type, e.reason, e.http_status) == (
        EventType.UNREADABLE,
        "non_ascii_target",
        400,
    )


async def test_a_failure_while_reading_does_not_stop_the_request(
    upstream_url: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def boom(*_: object) -> None:
        raise RuntimeError("a bug in the analysis")

    monkeypatch.setattr(events_module, "analyze", boom)
    audit = ListAuditLog()
    with caplog.at_level(logging.ERROR):
        async with gate(
            create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
        ) as client:
            response = await client.post("/graphql", content=MUTATION, headers=JSON)

    assert response.status_code == 200, "audit-only passes the request on"
    [e] = audit.events
    assert (e.event_type, e.reason) == (EventType.UNREADABLE, "internal_error")
    assert "a bug in the analysis" in caplog.text


async def test_every_request_gets_its_own_request_id(upstream_url: str) -> None:
    audit = ListAuditLog()
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        await client.post("/graphql", content=MUTATION, headers=JSON)
        await client.post("/graphql", content=MUTATION, headers=JSON)

    first, second = audit.events
    assert first.request_id != second.request_id
    assert len(first.request_id) >= 16


def test_the_stdout_log_writes_each_line_of_an_event_ending_with_a_newline() -> None:
    stream = io.StringIO()
    event = AuditEvent(
        event_type=EventType.MUTATION,
        time=__import__("datetime").datetime(
            2026, 12, 3, tzinfo=__import__("datetime").UTC
        ),
        request_id="r",
        email="e" * 2000,
    )

    StdoutAuditLog(stream).emit(event)

    lines = stream.getvalue().splitlines()
    assert len(lines) == len(event.to_lines()) > 1, "the line and its overflow lines"
    assert stream.getvalue().endswith("\n")
    assert json.loads(lines[0])["event_type"] == "mutation"


def test_the_stdout_log_writes_to_the_current_stdout_by_default(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from datetime import UTC, datetime

    StdoutAuditLog().emit(
        AuditEvent(
            event_type=EventType.MUTATION,
            time=datetime(2026, 12, 3, tzinfo=UTC),
            request_id="r",
        )
    )

    assert json.loads(capsys.readouterr().out)["request_id"] == "r"


LAUNCH = json.dumps(
    {
        "query": "mutation L($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename } }",
        "variables": {
            "p": {
                "selector": {
                    "jobName": "daily",
                    "repositoryName": "etl",
                    "repositoryLocationName": "prod",
                },
                "runConfigData": {"ops": {"a": {"config": {"n": 3}}}},
            }
        },
    }
)


async def test_a_launch_through_the_gate_records_its_run_config(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    async with gate(
        create_app(upstream_url, audit=audit, authenticator=ALLOW_ALL)
    ) as client:
        await client.post("/graphql", content=LAUNCH, headers=JSON)

    [e] = audit.events
    assert json.loads(e.run_config or "null") == {"ops": {"a": {"config": {"n": 3}}}}


async def test_a_launch_through_the_gate_leaves_the_run_config_out_when_told_to(
    upstream_url: str,
) -> None:
    audit = ListAuditLog()
    async with gate(
        create_app(
            upstream_url,
            audit=audit,
            policy=Policy(record_run_config=False),
            authenticator=ALLOW_ALL,
        )
    ) as client:
        response = await client.post("/graphql", content=LAUNCH, headers=JSON)

    assert response.status_code == 200
    [e] = audit.events
    assert e.run_config is None
    assert e.targets == ("job:prod/etl/daily",)


def test_the_stdout_log_cuts_the_run_config_at_its_own_limit() -> None:
    from datetime import UTC, datetime

    stream = io.StringIO()
    event = AuditEvent(
        event_type=EventType.MUTATION,
        time=datetime(2026, 12, 3, tzinfo=UTC),
        request_id="r",
        run_config="c" * 500,
    )

    StdoutAuditLog(stream, max_run_config=100).emit(event)

    lines = [json.loads(x) for x in stream.getvalue().splitlines()]
    assert lines[0]["run_config"] == "c" * 100
    assert lines[0]["truncated"] == ["run_config"]
    assert any(
        x["event_type"] == "overflow" and x["field"] == "run_config" for x in lines
    )
