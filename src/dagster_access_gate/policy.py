from dataclasses import dataclass, field

from dagster_access_gate.proxy_limits import (
    BODY_TIMEOUT,
    MAX_REQUEST_BODY,
    MAX_RESPONSE,
)
from dagster_access_gate.record import Mode
from dagster_access_gate.roles import RoleMap


@dataclass(frozen=True)
class Policy:
    """What the gate does with a request, apart from who is asking and where it goes.

    These come from the settings as one value, so that a field that is added here reaches
    the app without a line that has to be remembered in `server.py`.
    """

    mode: Mode = Mode.AUDIT_ONLY
    roles: RoleMap = field(default_factory=RoleMap)
    # Whether the run config of a launch is recorded.
    record_run_config: bool = True
    # The most of an answer that is read, to find what a mutation made.
    max_response: int = MAX_RESPONSE
    # The most of a request body that is taken in, and the seconds that it may take to arrive.
    max_request_body: int = MAX_REQUEST_BODY
    body_timeout: float = BODY_TIMEOUT
    # Whether a mutation that a browser can send with no preflight (a GET, a POST that is not JSON) is let through in enforce.
    allow_simple_mutations: bool = False
