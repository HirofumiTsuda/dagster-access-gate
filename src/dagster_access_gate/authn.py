import re
from pathlib import Path
from typing import Final, Protocol

import httpx
from starlette.datastructures import Headers

from dagster_access_gate.alb import AlbAuthenticator, AlbKeys
from dagster_access_gate.alb_settings import ALB_KEYS_URL_VARIABLE, AlbSettings
from dagster_access_gate.identity import (
    Identity,
    JwtVerifier,
    KeySource,
    Rejected,
    Rejection,
    UrlKeys,
    load_key_file,
)
from dagster_access_gate.jwt_settings import (
    JWT_JWKS_URL_VARIABLE,
    JWT_KEY_FILE_VARIABLE,
    JwtSettings,
)
from dagster_access_gate.settings_error import SettingsError

BEARER: Final = re.compile(r"^bearer(\s+|$)", re.IGNORECASE)


class Authenticator(Protocol):
    """Tells who a request is from its headers, or why it cannot."""

    # The headers that hold a credential for the gate, so that they are not passed on.
    credential_headers: frozenset[str]

    async def identify(self, headers: Headers) -> Identity | Rejected: ...


class JwtAuthenticator:
    def __init__(self, verifier: JwtVerifier, header: str) -> None:
        self._verifier = verifier
        self._header = header
        self.credential_headers = frozenset({header.lower()})

    async def identify(self, headers: Headers) -> Identity | Rejected:
        values = headers.getlist(self._header)
        if not values:
            return Rejected(Rejection.NO_TOKEN)
        if len(values) > 1:
            # Which of two headers counts is not something to guess: the gate and
            # another reader could pick differently.
            return Rejected(Rejection.MALFORMED)
        token = BEARER.sub("", values[0].strip(), count=1).strip()
        if not token:
            return Rejected(Rejection.NO_TOKEN)
        return await self._verifier.verify(token)


def build_authenticator(
    settings: JwtSettings | AlbSettings, client: httpx.AsyncClient
) -> Authenticator:
    """Make the authenticator from the settings; whatever is wrong stops the start."""
    if isinstance(settings, AlbSettings):
        try:
            return AlbAuthenticator(
                AlbKeys(settings.keys_url, client),
                settings.arn,
                subject_claim=settings.subject_claim,
                email_claim=settings.email_claim,
                groups_claim=settings.groups_claim,
                leeway=settings.leeway,
            )
        except ValueError as error:
            raise SettingsError(f"{ALB_KEYS_URL_VARIABLE}: {error}") from error
    keys: KeySource
    if settings.key_file:
        try:
            keys = load_key_file(Path(settings.key_file))
        except OSError as error:
            raise SettingsError(
                f"{JWT_KEY_FILE_VARIABLE} cannot be read: {error}"
            ) from error
        except ValueError as error:
            raise SettingsError(f"{JWT_KEY_FILE_VARIABLE}: {error}") from error
    else:
        assert settings.jwks_url is not None
        try:
            keys = UrlKeys(settings.jwks_url, client)
        except ValueError as error:
            raise SettingsError(f"{JWT_JWKS_URL_VARIABLE}: {error}") from error
    try:
        verifier = JwtVerifier(
            keys,
            issuers=settings.issuers,
            audiences=settings.audiences,
            algorithms=settings.algorithms,
            leeway=settings.leeway,
            subject_claim=settings.subject_claim,
            email_claim=settings.email_claim,
            groups_claim=settings.groups_claim,
        )
    except ValueError as error:
        raise SettingsError(str(error)) from error
    return JwtAuthenticator(verifier, settings.header)
