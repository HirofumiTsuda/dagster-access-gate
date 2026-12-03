from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final
from urllib.parse import urlsplit

from dagster_access_gate.proxy_limits import MAX_RESPONSE
from dagster_access_gate.record import MAX_RUN_CONFIG

UPSTREAM_VARIABLE: Final = "DAGSTER_ACCESS_GATE_UPSTREAM"
HOST_VARIABLE: Final = "DAGSTER_ACCESS_GATE_HOST"
PORT_VARIABLE: Final = "DAGSTER_ACCESS_GATE_PORT"
RECORD_RUN_CONFIG_VARIABLE: Final = "DAGSTER_ACCESS_GATE_RECORD_RUN_CONFIG"
MAX_RUN_CONFIG_VARIABLE: Final = "DAGSTER_ACCESS_GATE_MAX_RUN_CONFIG"
MAX_RESPONSE_VARIABLE: Final = "DAGSTER_ACCESS_GATE_MAX_RESPONSE"

DEFAULT_HOST: Final = "0.0.0.0"
DEFAULT_PORT: Final = 8080
HTTP_SCHEMES: Final = frozenset({"http", "https"})
TRUE_WORDS: Final = frozenset({"true", "1", "yes", "on"})
FALSE_WORDS: Final = frozenset({"false", "0", "no", "off"})


class SettingsError(Exception):
    """The gate refuses to start with this configuration."""


@dataclass(frozen=True)
class Settings:
    upstream: str
    host: str
    port: int
    record_run_config: bool = True
    max_run_config: int = MAX_RUN_CONFIG
    max_response: int = MAX_RESPONSE

    @classmethod
    def from_environ(cls, environ: Mapping[str, str]) -> "Settings":
        return cls(
            upstream=_upstream(environ.get(UPSTREAM_VARIABLE, "")),
            host=environ.get(HOST_VARIABLE, DEFAULT_HOST),
            port=_port(environ.get(PORT_VARIABLE)),
            record_run_config=_yes_or_no(environ.get(RECORD_RUN_CONFIG_VARIABLE)),
            max_run_config=_positive(
                environ.get(MAX_RUN_CONFIG_VARIABLE),
                MAX_RUN_CONFIG_VARIABLE,
                MAX_RUN_CONFIG,
            ),
            max_response=_positive(
                environ.get(MAX_RESPONSE_VARIABLE), MAX_RESPONSE_VARIABLE, MAX_RESPONSE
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
            f"{PORT_VARIABLE} must be a number, got {value!r}"
        ) from None


def _yes_or_no(value: str | None) -> bool:
    if value is None:
        return True
    word = value.strip().lower()
    if word in TRUE_WORDS:
        return True
    if word in FALSE_WORDS:
        return False
    raise SettingsError(
        f"{RECORD_RUN_CONFIG_VARIABLE} must be true or false, got {value!r}"
    )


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
