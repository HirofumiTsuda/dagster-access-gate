import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Final
from urllib.parse import urlsplit

from dagster_access_gate.alb_settings import AlbSettings, read_identity
from dagster_access_gate.jwt_settings import JWT_GROUPS_CLAIM_VARIABLE, JwtSettings
from dagster_access_gate.policy import Policy
from dagster_access_gate.proxy_limits import (
    BODY_TIMEOUT,
    MAX_REQUEST_BODY,
    MAX_RESPONSE,
)
from dagster_access_gate.record import MAX_RUN_CONFIG, Mode
from dagster_access_gate.roles import RoleMap
from dagster_access_gate.roles_settings import (
    DEFAULT_ROLE_VARIABLE,
    MODE_VARIABLE,
    ROLES_GROUPS_VARIABLE,
    ROLES_USERS_VARIABLE,
    read_mode,
    read_roles,
)
from dagster_access_gate.settings_error import SettingsError

UPSTREAM_VARIABLE: Final = "DAGSTER_ACCESS_GATE_UPSTREAM"
HOST_VARIABLE: Final = "DAGSTER_ACCESS_GATE_HOST"
PORT_VARIABLE: Final = "DAGSTER_ACCESS_GATE_PORT"
RECORD_RUN_CONFIG_VARIABLE: Final = "DAGSTER_ACCESS_GATE_RECORD_RUN_CONFIG"
MAX_RUN_CONFIG_VARIABLE: Final = "DAGSTER_ACCESS_GATE_MAX_RUN_CONFIG"
MAX_RESPONSE_VARIABLE: Final = "DAGSTER_ACCESS_GATE_MAX_RESPONSE"
ALLOW_SIMPLE_MUTATIONS_VARIABLE: Final = "DAGSTER_ACCESS_GATE_ALLOW_SIMPLE_MUTATIONS"
MAX_REQUEST_BODY_VARIABLE: Final = "DAGSTER_ACCESS_GATE_MAX_REQUEST_BODY"
REQUEST_BODY_TIMEOUT_VARIABLE: Final = "DAGSTER_ACCESS_GATE_REQUEST_BODY_TIMEOUT"

DEFAULT_HOST: Final = "0.0.0.0"
DEFAULT_PORT: Final = 8080
HTTP_SCHEMES: Final = frozenset({"http", "https"})
TRUE_WORDS: Final = frozenset({"true", "1", "yes", "on"})
FALSE_WORDS: Final = frozenset({"false", "0", "no", "off"})


@dataclass(frozen=True)
class Settings:
    upstream: str
    host: str
    port: int
    identity: JwtSettings | AlbSettings
    record_run_config: bool = True
    max_run_config: int = MAX_RUN_CONFIG
    max_response: int = MAX_RESPONSE
    max_request_body: int = MAX_REQUEST_BODY
    body_timeout: float = BODY_TIMEOUT
    allow_simple_mutations: bool = False
    mode: Mode = Mode.AUDIT_ONLY
    roles: RoleMap = field(default_factory=RoleMap)

    @property
    def policy(self) -> Policy:
        return Policy(
            mode=self.mode,
            roles=self.roles,
            record_run_config=self.record_run_config,
            max_response=self.max_response,
            max_request_body=self.max_request_body,
            body_timeout=self.body_timeout,
            allow_simple_mutations=self.allow_simple_mutations,
        )

    @classmethod
    def from_environ(cls, environ: Mapping[str, str]) -> "Settings":
        identity = read_identity(environ)
        mode = read_mode(environ.get(MODE_VARIABLE))
        roles = read_roles(environ)
        if mode is Mode.ENFORCE:
            _check_enforce(roles, identity)
        return cls(
            upstream=_upstream(environ.get(UPSTREAM_VARIABLE, "")),
            host=environ.get(HOST_VARIABLE, DEFAULT_HOST),
            port=_port(environ.get(PORT_VARIABLE)),
            identity=identity,
            mode=mode,
            roles=roles,
            record_run_config=_yes_or_no(
                environ.get(RECORD_RUN_CONFIG_VARIABLE),
                RECORD_RUN_CONFIG_VARIABLE,
                True,
            ),
            allow_simple_mutations=_yes_or_no(
                environ.get(ALLOW_SIMPLE_MUTATIONS_VARIABLE),
                ALLOW_SIMPLE_MUTATIONS_VARIABLE,
                False,
            ),
            max_run_config=_positive(
                environ.get(MAX_RUN_CONFIG_VARIABLE),
                MAX_RUN_CONFIG_VARIABLE,
                MAX_RUN_CONFIG,
            ),
            max_response=_positive(
                environ.get(MAX_RESPONSE_VARIABLE), MAX_RESPONSE_VARIABLE, MAX_RESPONSE
            ),
            max_request_body=_positive(
                environ.get(MAX_REQUEST_BODY_VARIABLE),
                MAX_REQUEST_BODY_VARIABLE,
                MAX_REQUEST_BODY,
            ),
            body_timeout=_seconds(
                environ.get(REQUEST_BODY_TIMEOUT_VARIABLE),
                REQUEST_BODY_TIMEOUT_VARIABLE,
                BODY_TIMEOUT,
            ),
        )


def _upstream(value: str) -> str:
    parts = urlsplit(value)
    if (
        parts.scheme not in HTTP_SCHEMES
        or not parts.netloc
        or parts.path not in ("", "/")
    ):
        raise SettingsError(
            f"{UPSTREAM_VARIABLE} must be the origin of the webserver, like http://127.0.0.1:3000"
        )
    if parts.query or parts.fragment:
        raise SettingsError(f"{UPSTREAM_VARIABLE} must not carry a query or a fragment")
    return f"{parts.scheme}://{parts.netloc}"


def _port(value: str | None) -> int:
    if value is None:
        return DEFAULT_PORT
    try:
        return int(value)
    except ValueError:
        raise SettingsError(
            f"{PORT_VARIABLE} must be a number, got {value!r}{_service_link_hint(value)}"
        ) from None


def _service_link_hint(value: str) -> str:
    """What to say when a port is a URL: Kubernetes writes one in the variable of a Service that has the name of the gate.

    Kubernetes puts in each pod a variable for each Service of the namespace, named after the Service and written like a
    link of Docker (`<SERVICE>_PORT=tcp://<ip>:<port>`). A Service called dagster-access-gate gives the very name of the port
    setting. A person who reads only "must be a number" looks for a typo that is not there.
    """
    if "://" not in value:
        return ""
    return (
        ". A value like this is what Kubernetes sets for a Service that is named dagster-access-gate: "
        "set enableServiceLinks: false on the pod, or give the Service another name"
    )


def _yes_or_no(value: str | None, variable: str, default: bool) -> bool:
    if value is None:
        return default
    word = value.strip().lower()
    if word in TRUE_WORDS:
        return True
    if word in FALSE_WORDS:
        return False
    raise SettingsError(f"{variable} must be true or false, got {value!r}")


def _positive(value: str | None, variable: str, default: int) -> int:
    if value is None:
        return default
    try:
        number = int(value)
    except ValueError:
        number = 0
    if number <= 0:
        raise SettingsError(f"{variable} must be a positive number, got {value!r}")
    return number


def _seconds(value: str | None, variable: str, default: float) -> float:
    if value is None:
        return default
    try:
        seconds = float(value)
    except ValueError:
        seconds = math.nan
    if not math.isfinite(seconds) or seconds <= 0:
        raise SettingsError(
            f"{variable} must be a number of seconds, more than zero, got {value!r}"
        )
    return seconds


def _check_enforce(roles: RoleMap, identity: JwtSettings | AlbSettings) -> None:
    # A gate that refuses what a user has no role for, and gives nobody a role, would refuse everything;
    # one that maps groups to roles and does not read the groups would give nobody a role either.
    if not roles.can_give_a_role():
        raise SettingsError(
            f"in {Mode.ENFORCE.value} mode nobody would get a role: set {ROLES_GROUPS_VARIABLE}, "
            f"{ROLES_USERS_VARIABLE} or {DEFAULT_ROLE_VARIABLE}"
        )
    if roles.groups and identity.groups_claim is None:
        raise SettingsError(
            f"{ROLES_GROUPS_VARIABLE} is set but {JWT_GROUPS_CLAIM_VARIABLE} is not: the groups are never read"
        )
