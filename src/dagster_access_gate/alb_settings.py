"""The settings of the `alb` source: which load balancer, and where the keys of its region are."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final
from urllib.parse import urlsplit

from dagster_access_gate.alb import keys_url_for, parse_alb_arn
from dagster_access_gate.identity import LOOPBACK_HOSTS
from dagster_access_gate.jwt_settings import (
    JWT_ALGORITHMS_VARIABLE,
    JWT_AUDIENCES_VARIABLE,
    JWT_EMAIL_CLAIM_VARIABLE,
    JWT_GROUPS_CLAIM_VARIABLE,
    JWT_HEADER_VARIABLE,
    JWT_ISSUERS_VARIABLE,
    JWT_JWKS_URL_VARIABLE,
    JWT_KEY_FILE_VARIABLE,
    JWT_LEEWAY_VARIABLE,
    JWT_SUBJECT_CLAIM_VARIABLE,
    JwtSettings,
    claim_from,
    leeway_from,
    read_jwt,
)
from dagster_access_gate.settings_error import SettingsError

PREFIX: Final = "DAGSTER_ACCESS_GATE_"
IDENTITY_VARIABLE: Final = PREFIX + "IDENTITY"
ALB_ARN_VARIABLE: Final = PREFIX + "ALB_ARN"
ALB_KEYS_URL_VARIABLE: Final = PREFIX + "ALB_KEYS_URL"

# What only the jwt source uses: with the alb source, setting one would make a person believe that it is in force.
JWT_ONLY: Final = (
    JWT_JWKS_URL_VARIABLE,
    JWT_KEY_FILE_VARIABLE,
    JWT_ISSUERS_VARIABLE,
    JWT_AUDIENCES_VARIABLE,
    JWT_ALGORITHMS_VARIABLE,
    JWT_HEADER_VARIABLE,
)
ALB_ONLY: Final = (ALB_ARN_VARIABLE, ALB_KEYS_URL_VARIABLE)


@dataclass(frozen=True)
class AlbSettings:
    arn: str
    region: str
    keys_url: str
    leeway: float
    subject_claim: str
    email_claim: str
    groups_claim: str | None


def read_identity(environ: Mapping[str, str]) -> JwtSettings | AlbSettings:
    source = environ.get(IDENTITY_VARIABLE)
    if source is None or source.strip().lower() == "jwt":
        for name in ALB_ONLY:
            if environ.get(name):
                raise SettingsError(
                    f"{name} is set, but {IDENTITY_VARIABLE} is not alb: it would not be used"
                )
        return read_jwt(environ)
    if source.strip().lower() != "alb":
        raise SettingsError(f"{IDENTITY_VARIABLE} must be jwt or alb, got {source!r}")
    return read_alb(environ)


def read_alb(environ: Mapping[str, str]) -> AlbSettings:
    for name in JWT_ONLY:
        if name in environ:
            raise SettingsError(
                f"{name} is set, but {IDENTITY_VARIABLE} is alb: the keys come from the region of the load balancer"
            )
    arn = environ.get(ALB_ARN_VARIABLE)
    if not arn:
        raise SettingsError(
            f"{IDENTITY_VARIABLE}=alb needs {ALB_ARN_VARIABLE}, the ARN of the load balancer"
        )
    try:
        parsed = parse_alb_arn(arn)
    except ValueError as error:
        raise SettingsError(f"{ALB_ARN_VARIABLE}: {error}") from error
    keys_url = environ.get(ALB_KEYS_URL_VARIABLE) or keys_url_for(parsed.region)
    parts = urlsplit(keys_url)
    if not parts.netloc or not (
        parts.scheme == "https"
        or (parts.scheme == "http" and parts.hostname in LOOPBACK_HOSTS)
    ):
        raise SettingsError(
            f"{ALB_KEYS_URL_VARIABLE} must be an https URL (http only on the loopback), got {keys_url!r}"
        )
    return AlbSettings(
        arn=parsed.arn,
        region=parsed.region,
        keys_url=keys_url.rstrip("/"),
        leeway=leeway_from(environ.get(JWT_LEEWAY_VARIABLE)),
        subject_claim=claim_from(
            environ.get(JWT_SUBJECT_CLAIM_VARIABLE), JWT_SUBJECT_CLAIM_VARIABLE, "sub"
        ),
        email_claim=claim_from(
            environ.get(JWT_EMAIL_CLAIM_VARIABLE), JWT_EMAIL_CLAIM_VARIABLE, "email"
        ),
        groups_claim=environ.get(JWT_GROUPS_CLAIM_VARIABLE) or None,
    )
