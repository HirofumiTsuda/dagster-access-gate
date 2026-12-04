import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final
from urllib.parse import urlsplit

from dagster_access_gate.identity import (
    ALLOWED_ALGORITHMS,
    DEFAULT_ALGORITHMS,
    LOOPBACK_HOSTS,
)
from dagster_access_gate.proxy_limits import MAX_RESPONSE
from dagster_access_gate.record import MAX_RUN_CONFIG

UPSTREAM_VARIABLE: Final = "DAGSTER_ACCESS_GATE_UPSTREAM"
HOST_VARIABLE: Final = "DAGSTER_ACCESS_GATE_HOST"
PORT_VARIABLE: Final = "DAGSTER_ACCESS_GATE_PORT"
RECORD_RUN_CONFIG_VARIABLE: Final = "DAGSTER_ACCESS_GATE_RECORD_RUN_CONFIG"
MAX_RUN_CONFIG_VARIABLE: Final = "DAGSTER_ACCESS_GATE_MAX_RUN_CONFIG"
MAX_RESPONSE_VARIABLE: Final = "DAGSTER_ACCESS_GATE_MAX_RESPONSE"

JWT_PREFIX: Final = "DAGSTER_ACCESS_GATE_JWT_"
JWT_HEADER_VARIABLE: Final = JWT_PREFIX + "HEADER"
JWT_JWKS_URL_VARIABLE: Final = JWT_PREFIX + "JWKS_URL"
JWT_KEY_FILE_VARIABLE: Final = JWT_PREFIX + "KEY_FILE"
JWT_ISSUERS_VARIABLE: Final = JWT_PREFIX + "ISSUERS"
JWT_AUDIENCES_VARIABLE: Final = JWT_PREFIX + "AUDIENCES"
JWT_ALGORITHMS_VARIABLE: Final = JWT_PREFIX + "ALGORITHMS"
JWT_LEEWAY_VARIABLE: Final = JWT_PREFIX + "LEEWAY"
JWT_SUBJECT_CLAIM_VARIABLE: Final = JWT_PREFIX + "SUBJECT_CLAIM"
JWT_EMAIL_CLAIM_VARIABLE: Final = JWT_PREFIX + "EMAIL_CLAIM"
JWT_GROUPS_CLAIM_VARIABLE: Final = JWT_PREFIX + "GROUPS_CLAIM"

DEFAULT_JWT_HEADER: Final = "Authorization"
DEFAULT_LEEWAY: Final = 30.0
# What RFC 9110 allows in the name of a header.
HEADER_NAME: Final = re.compile(r"^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")

DEFAULT_HOST: Final = "0.0.0.0"
DEFAULT_PORT: Final = 8080
HTTP_SCHEMES: Final = frozenset({"http", "https"})
TRUE_WORDS: Final = frozenset({"true", "1", "yes", "on"})
FALSE_WORDS: Final = frozenset({"false", "0", "no", "off"})


class SettingsError(Exception):
    """The gate refuses to start with this configuration."""


@dataclass(frozen=True)
class JwtSettings:
    """How a request is told who it is: where the token is, and who may have issued it."""

    header: str
    jwks_url: str | None
    key_file: str | None
    issuers: tuple[str, ...]
    audiences: tuple[str, ...]
    algorithms: tuple[str, ...]
    leeway: float
    subject_claim: str
    email_claim: str
    groups_claim: str | None


@dataclass(frozen=True)
class Settings:
    upstream: str
    host: str
    port: int
    jwt: JwtSettings
    record_run_config: bool = True
    max_run_config: int = MAX_RUN_CONFIG
    max_response: int = MAX_RESPONSE

    @classmethod
    def from_environ(cls, environ: Mapping[str, str]) -> "Settings":
        return cls(
            upstream=_upstream(environ.get(UPSTREAM_VARIABLE, "")),
            host=environ.get(HOST_VARIABLE, DEFAULT_HOST),
            port=_port(environ.get(PORT_VARIABLE)),
            jwt=_jwt(environ),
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


def _jwt(environ: Mapping[str, str]) -> JwtSettings:
    # An identity is not optional: a request with none is refused, so a gate with no way
    # to tell who a request is would refuse everything, and one that skipped the check
    # would record nobody. Either way it does not start.
    url = environ.get(JWT_JWKS_URL_VARIABLE)
    key_file = environ.get(JWT_KEY_FILE_VARIABLE)
    if not url and not key_file:
        raise SettingsError(
            "no identity is configured: the gate needs the public keys of the login in front of it, "
            f"from {JWT_JWKS_URL_VARIABLE} or from {JWT_KEY_FILE_VARIABLE}, "
            f"and {JWT_ISSUERS_VARIABLE} and {JWT_AUDIENCES_VARIABLE}"
        )
    if url and key_file:
        raise SettingsError(
            f"set only one of {JWT_JWKS_URL_VARIABLE} and {JWT_KEY_FILE_VARIABLE}"
        )
    if url:
        _check_keys_url(url)
    return JwtSettings(
        header=_header(environ.get(JWT_HEADER_VARIABLE)),
        jwks_url=url or None,
        key_file=key_file or None,
        issuers=_list(
            environ.get(JWT_ISSUERS_VARIABLE), JWT_ISSUERS_VARIABLE, required=True
        ),
        audiences=_list(
            environ.get(JWT_AUDIENCES_VARIABLE), JWT_AUDIENCES_VARIABLE, required=True
        ),
        algorithms=_algorithms(environ.get(JWT_ALGORITHMS_VARIABLE)),
        leeway=_leeway(environ.get(JWT_LEEWAY_VARIABLE)),
        subject_claim=_claim(
            environ.get(JWT_SUBJECT_CLAIM_VARIABLE), JWT_SUBJECT_CLAIM_VARIABLE, "sub"
        ),
        email_claim=_claim(
            environ.get(JWT_EMAIL_CLAIM_VARIABLE), JWT_EMAIL_CLAIM_VARIABLE, "email"
        ),
        groups_claim=(environ.get(JWT_GROUPS_CLAIM_VARIABLE) or None),
    )


def _check_keys_url(url: str) -> None:
    parts = urlsplit(url)
    secure = parts.scheme == "https" or (
        parts.scheme == "http" and parts.hostname in LOOPBACK_HOSTS
    )
    if not secure or not parts.netloc:
        raise SettingsError(
            f"{JWT_JWKS_URL_VARIABLE} must be an https URL (http only on the loopback), got {url!r}"
        )


def _header(value: str | None) -> str:
    if value is None:
        return DEFAULT_JWT_HEADER
    if not HEADER_NAME.match(value):
        raise SettingsError(
            f"{JWT_HEADER_VARIABLE} must be the name of an HTTP header, got {value!r}"
        )
    return value


def _list(value: str | None, variable: str, *, required: bool) -> tuple[str, ...]:
    items = tuple(item.strip() for item in (value or "").split(",") if item.strip())
    if required and not items:
        raise SettingsError(f"{variable} needs at least one value, separated by commas")
    return items


def _algorithms(value: str | None) -> tuple[str, ...]:
    if value is None:
        return DEFAULT_ALGORITHMS
    names = _list(value, JWT_ALGORITHMS_VARIABLE, required=True)
    unknown = [n for n in names if n not in ALLOWED_ALGORITHMS]
    if unknown:
        raise SettingsError(
            f"{JWT_ALGORITHMS_VARIABLE} may hold only {sorted(ALLOWED_ALGORITHMS)} (never none or HMAC), got {unknown}"
        )
    return names


def _leeway(value: str | None) -> float:
    if value is None:
        return DEFAULT_LEEWAY
    try:
        seconds = float(value)
    except ValueError:
        seconds = math.nan
    if not math.isfinite(seconds) or seconds < 0:
        raise SettingsError(
            f"{JWT_LEEWAY_VARIABLE} must be a number of seconds, zero or more, got {value!r}"
        )
    return seconds


def _claim(value: str | None, variable: str, default: str) -> str:
    if value is None:
        return default
    if not value.strip():
        raise SettingsError(f"{variable} must be the name of a claim")
    return value.strip()
