from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final
from urllib.parse import urlsplit

UPSTREAM_VARIABLE: Final = "DAGSTER_ACCESS_GATE_UPSTREAM"
HOST_VARIABLE: Final = "DAGSTER_ACCESS_GATE_HOST"
PORT_VARIABLE: Final = "DAGSTER_ACCESS_GATE_PORT"

DEFAULT_HOST: Final = "0.0.0.0"
DEFAULT_PORT: Final = 8080
HTTP_SCHEMES: Final = frozenset({"http", "https"})


class SettingsError(Exception):
    """The gate refuses to start with this configuration."""


@dataclass(frozen=True)
class Settings:
    upstream: str
    host: str
    port: int

    @classmethod
    def from_environ(cls, environ: Mapping[str, str]) -> "Settings":
        return cls(
            upstream=_upstream(environ.get(UPSTREAM_VARIABLE, "")),
            host=environ.get(HOST_VARIABLE, DEFAULT_HOST),
            port=_port(environ.get(PORT_VARIABLE)),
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
