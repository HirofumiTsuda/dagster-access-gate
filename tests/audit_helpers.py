from typing import Any

from dagster_access_gate.record import AuditEvent

NO_HEADERS: dict[str, str] = {}
JSON_HEADERS = {"Content-Type": "application/json"}
KILL = 'terminateRun(runId: "x") { __typename }'
LAUNCH = "launchRun(executionParams: {}) { __typename }"


class ListAuditLog:
    """Keeps what would have been written."""

    def __init__(self) -> None:
        self.events: list[AuditEvent] = []

    def emit(self, event: AuditEvent) -> None:
        self.events.append(event)


def case(
    method: str = "POST",
    target: str = "/graphql",
    headers: dict[str, str] | None = None,
    body: str = "",
) -> dict[str, Any]:
    return {"method": method, "target": target, "headers": headers or {}, "body": body}
