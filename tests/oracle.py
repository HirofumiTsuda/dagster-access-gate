"""Run Dagster's own request reader, and record what it would hand to the executor.

The answer to "how does Dagster read this request" is Dagster's code, so the
tests ask it: `graphql_http_endpoint` runs as it is shipped, on a server whose
`execute_graphql_request` only records its arguments.
"""

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dagster_webserver.graphql import GraphQLServer
from starlette.requests import Request
from starlette.responses import JSONResponse

CORPUS = Path(__file__).parent / "corpus" / "graphql_requests.json"


@dataclass(frozen=True)
class Executed:
    query: object
    variables: object
    operation_name: object


@dataclass(frozen=True)
class NotExecuted:
    """Dagster answered itself (or failed) and ran nothing."""

    graphiql: bool


class RecordingServer(GraphQLServer[Any]):
    def __init__(self) -> None:
        self.recorded: Executed | None = None
        super().__init__()

    def build_graphql_schema(self) -> Any:
        return None

    def build_graphql_middleware(self) -> list[Any]:
        return []

    def build_middleware(self) -> list[Any]:
        return []

    def build_routes(self) -> list[Any]:
        return []

    def _make_request_context(self, conn: Any) -> Any:
        raise AssertionError("the recording server never opens a request context")

    async def execute_graphql_request(  # type: ignore[override]
        self,
        request: Request,
        query: Any,
        variables: Any,
        operation_name: Any,
    ) -> JSONResponse:
        self.recorded = Executed(query, variables, operation_name)
        return JSONResponse({"data": None})


def load_corpus() -> list[dict[str, Any]]:
    return json.loads(CORPUS.read_text())


def make_request(case: dict[str, Any]) -> Request:
    path, _, query_string = case["target"].partition("?")
    body = (
        bytes.fromhex(case["body_hex"]) if "body_hex" in case else case["body"].encode()
    )
    headers = [(k.lower().encode(), v.encode()) for k, v in case["headers"].items()]
    scope = {
        "type": "http",
        "method": case["method"],
        "path": path,
        "raw_path": path.encode(),
        "query_string": query_string.encode(),
        "headers": headers,
    }
    sent = False

    async def receive() -> dict[str, Any]:
        nonlocal sent
        if sent:
            return {"type": "http.disconnect"}
        sent = True
        return {"type": "http.request", "body": body, "more_body": False}

    return Request(scope, receive)


async def dagster_reads(case: dict[str, Any]) -> Executed | NotExecuted:
    server = RecordingServer()
    try:
        response = await server.graphql_http_endpoint(make_request(case))
    except Exception:  # noqa: BLE001 - any failure of Dagster means nothing ran
        # Dagster fails on the way (a body that is not an object, bytes that are
        # not UTF-8): the server answers 500 and nothing is executed.
        return NotExecuted(graphiql=False)
    if server.recorded is not None:
        return server.recorded
    return NotExecuted(
        graphiql=response.headers.get("content-type", "").startswith("text/html")
    )
