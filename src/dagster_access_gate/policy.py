from dataclasses import dataclass, field

from dagster_access_gate.proxy_limits import MAX_RESPONSE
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
