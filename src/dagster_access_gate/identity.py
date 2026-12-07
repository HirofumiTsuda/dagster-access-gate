import asyncio
import json
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, Final, Protocol
from urllib.parse import urlsplit

import httpx
import jwt
from cryptography.hazmat.primitives import serialization
from jwt import PyJWK
from jwt.exceptions import InvalidSubjectError

# Asymmetric algorithms only. `none` and the HMAC ones (HS*) are never allowed: with
# HMAC the key that checks a token is the key that makes one, and a public key, which
# anyone can read, has been used that way (the key-confusion attack).
ALLOWED_ALGORITHMS: Final = frozenset(
    {"ES256", "ES384", "ES512", "RS256", "RS384", "RS512", "PS256", "PS384", "PS512"}
)
DEFAULT_ALGORITHMS: Final = ("ES256", "RS256")
USABLE_KEY_TYPES: Final = frozenset({"EC", "RSA"})
LOOPBACK_HOSTS: Final = frozenset({"127.0.0.1", "localhost", "::1"})
MAX_TOKEN_LENGTH: Final = 32_768
MAX_KEYS_RESPONSE: Final = 1_048_576
REQUIRED_CLAIMS: Final = ("exp", "iss", "aud")


class Rejection(StrEnum):
    NO_TOKEN = "no_token"
    MALFORMED = "malformed"
    ALGORITHM_NOT_ALLOWED = "algorithm_not_allowed"
    UNKNOWN_KEY = "unknown_key"
    KEYS_UNAVAILABLE = "keys_unavailable"
    BAD_SIGNATURE = "bad_signature"
    EXPIRED = "expired"
    NOT_YET_VALID = "not_yet_valid"
    WRONG_ISSUER = "wrong_issuer"
    WRONG_AUDIENCE = "wrong_audience"
    MISSING_CLAIM = "missing_claim"
    NO_SUBJECT = "no_subject"
    WRONG_SIGNER = "wrong_signer"


@dataclass(frozen=True)
class Identity:
    subject: str
    email: str | None = None
    groups: tuple[str, ...] = ()


@dataclass(frozen=True)
class Rejected:
    reason: Rejection


class KeysUnavailable(Exception):
    """The public keys could not be had: the gate refuses, it does not guess."""


class KeySource(Protocol):
    async def key_for(self, kid: str | None) -> PyJWK | None: ...


class StaticKeys:
    """Public keys that were read once: a JWKS, or one key from a PEM file."""

    def __init__(self, keys: Sequence[PyJWK], anonymous: PyJWK | None = None) -> None:
        self._by_kid = {k.key_id: k for k in keys if k.key_id}
        self._all = list(keys)
        self._anonymous = anonymous

    @classmethod
    def from_jwks(cls, data: Any) -> "StaticKeys":
        listed = data.get("keys") if isinstance(data, dict) else None
        if not isinstance(listed, list):
            raise ValueError("a key set has a list of keys")  # noqa: TRY004 - callers catch ValueError
        keys: list[PyJWK] = []
        for item in listed:
            if not isinstance(item, dict) or item.get("kty") not in USABLE_KEY_TYPES:
                continue  # a symmetric key (`oct`) is not a public key, and is never used
            if item.get("use", "sig") != "sig":
                continue
            try:
                keys.append(PyJWK(item))
            except jwt.PyJWTError:
                continue
        if not keys:
            raise ValueError("the key set has no usable public key")
        return cls(keys)

    @classmethod
    def from_pem(cls, data: bytes) -> "StaticKeys":
        if b"PRIVATE" in data:
            raise ValueError(
                "this file holds a private key: the gate only needs the public one"
            )
        try:
            public = serialization.load_pem_public_key(data)
        except ValueError as error:
            raise ValueError("this file is not a public key in PEM form") from error
        jwk = json.loads(
            jwt.get_algorithm_by_name(_algorithm_of(public)).to_jwk(public)
        )
        key = PyJWK(jwk)
        return cls([key], anonymous=key)

    async def key_for(self, kid: str | None) -> PyJWK | None:
        if self._anonymous is not None:
            return self._anonymous
        if kid is not None:
            return self._by_kid.get(kid)
        return self._all[0] if len(self._all) == 1 else None


def _algorithm_of(public_key: Any) -> str:
    from cryptography.hazmat.primitives.asymmetric import ec, rsa

    if isinstance(public_key, ec.EllipticCurvePublicKey):
        return "ES256"
    if isinstance(public_key, rsa.RSAPublicKey):
        return "RS256"
    raise ValueError("this public key is neither an EC nor an RSA key")


def load_key_file(path: Path) -> StaticKeys:
    """Read the keys from a file: a JWKS (JSON) or a public key (PEM)."""
    data = path.read_bytes()
    if data.lstrip().startswith(b"{"):
        try:
            return StaticKeys.from_jwks(json.loads(data))
        except json.JSONDecodeError as error:
            raise ValueError(f"{path} is not a key set") from error
    if b"-----BEGIN" in data:
        return StaticKeys.from_pem(data)
    raise ValueError(
        f"{path} holds no key: it must be a JWKS or a public key in PEM form"
    )


class UrlKeys:
    """Public keys from a JWKS URL, kept by `kid`.

    An unknown `kid` is answered from what is known, and the URL is asked again at most
    once in `min_refresh_interval` seconds, so that a token with a `kid` made up by an
    attacker cannot make the gate fetch keys on every request. The keys are taken again
    after `max_age`, so that a key that the IdP has withdrawn stops working; when that
    fails the keys that were fetched before keep working.
    """

    def __init__(
        self,
        url: str,
        client: httpx.AsyncClient,
        *,
        min_refresh_interval: float = 30.0,
        max_age: float = 3600.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        parts = urlsplit(url)
        if parts.scheme != "https" and not (
            parts.scheme == "http" and parts.hostname in LOOPBACK_HOSTS
        ):
            raise ValueError(
                "the URL of the keys must be https (http only on the loopback)"
            )
        self._url = url
        self._client = client
        self._min_refresh_interval = min_refresh_interval
        self._max_age = max_age
        self._clock = clock
        self._keys: StaticKeys | None = None
        self._fetched_at = 0.0
        self._last_attempt: float | None = None
        self._lock = asyncio.Lock()

    async def key_for(self, kid: str | None) -> PyJWK | None:
        if self._keys is not None and not self._expired():
            key = await self._keys.key_for(kid)
            if key is not None or not self._may_refresh():
                return key
        async with self._lock:
            # Another request may have refreshed the keys while this one waited.
            if self._keys is not None and not self._expired():
                key = await self._keys.key_for(kid)
                if key is not None or not self._may_refresh():
                    return key
            if self._keys is None or self._may_refresh():
                await self._refresh()
            if self._keys is None:
                raise KeysUnavailable("the keys have not been fetched")
            return await self._keys.key_for(kid)

    def _expired(self) -> bool:
        return self._clock() - self._fetched_at >= self._max_age

    def _may_refresh(self) -> bool:
        return (
            self._last_attempt is None
            or self._clock() - self._last_attempt >= self._min_refresh_interval
        )

    async def _refresh(self) -> None:
        self._last_attempt = self._clock()
        try:
            # No redirect: a key set that sends the gate somewhere else is not trusted.
            response = await self._client.get(self._url, follow_redirects=False)
            if (
                response.status_code != httpx.codes.OK
                or len(response.content) > MAX_KEYS_RESPONSE
            ):
                raise KeysUnavailable(f"the keys answered {response.status_code}")
            self._keys = StaticKeys.from_jwks(response.json())
            self._fetched_at = self._clock()
        except (httpx.HTTPError, ValueError, KeysUnavailable) as error:
            if self._keys is None:
                raise KeysUnavailable(str(error)) from error
            # The keys of before keep working: a failed refresh must not log everybody out.


class JwtVerifier:
    def __init__(
        self,
        keys: KeySource,
        *,
        issuers: Sequence[str],
        audiences: Sequence[str],
        algorithms: Sequence[str] = DEFAULT_ALGORITHMS,
        leeway: float = 30,
        subject_claim: str = "sub",
        email_claim: str = "email",
        groups_claim: str | None = None,
    ) -> None:
        if not algorithms or any(a not in ALLOWED_ALGORITHMS for a in algorithms):
            raise ValueError(
                f"the algorithms must be some of {sorted(ALLOWED_ALGORITHMS)}, never none or HMAC"
            )
        if not issuers or not all(isinstance(i, str) and i for i in issuers):
            raise ValueError("at least one issuer is needed, and none may be empty")
        if not audiences or not all(isinstance(a, str) and a for a in audiences):
            raise ValueError("at least one audience is needed, and none may be empty")
        self._keys = keys
        self._issuers = list(issuers)
        self._audiences = list(audiences)
        self._algorithms = frozenset(algorithms)
        self._leeway = leeway
        self._subject_claim = subject_claim
        self._email_claim = email_claim
        self._groups_claim = groups_claim

    async def verify(self, token: str) -> Identity | Rejected:
        if (
            not isinstance(token, str)
            or not token.strip()
            or len(token) > MAX_TOKEN_LENGTH
        ):
            return Rejected(Rejection.MALFORMED)
        try:
            header = jwt.get_unverified_header(token)
        except (jwt.PyJWTError, ValueError, UnicodeError):
            return Rejected(Rejection.MALFORMED)
        algorithm = header.get("alg")
        if algorithm not in self._algorithms:
            return Rejected(Rejection.ALGORITHM_NOT_ALLOWED)
        kid = header.get("kid")
        try:
            # The `kid` only picks among the keys that the gate holds: it is never a URL.
            key = await self._keys.key_for(kid if isinstance(kid, str) else None)
        except KeysUnavailable:
            return Rejected(Rejection.KEYS_UNAVAILABLE)
        if key is None:
            return Rejected(Rejection.UNKNOWN_KEY)
        try:
            payload = jwt.decode(
                token,
                key.key,
                algorithms=[algorithm],
                audience=self._audiences,
                issuer=self._issuers,
                leeway=self._leeway,
                options={"require": list(REQUIRED_CLAIMS)},
            )
        except jwt.PyJWTError as error:
            return Rejected(_rejection_for(error))
        return self._identity(payload)

    def _identity(self, payload: dict[str, Any]) -> Identity | Rejected:
        return identity_from(
            payload, self._subject_claim, self._email_claim, self._groups_claim
        )


def identity_from(
    payload: dict[str, Any],
    subject_claim: str,
    email_claim: str,
    groups_claim: str | None,
) -> Identity | Rejected:
    """Who a payload that has been verified names."""
    subject = payload.get(subject_claim)
    if not isinstance(subject, str) or not subject:
        return Rejected(Rejection.NO_SUBJECT)
    email = payload.get(email_claim)
    groups = payload.get(groups_claim) if groups_claim else None
    return Identity(
        subject,
        email if isinstance(email, str) and email else None,
        tuple(groups)
        if isinstance(groups, list) and all(isinstance(g, str) for g in groups)
        else (),
    )


def _rejection_for(error: jwt.PyJWTError) -> Rejection:
    # Most specific first: several of these are subclasses of the ones below them.
    table: list[tuple[type[jwt.PyJWTError], Rejection]] = [
        (jwt.MissingRequiredClaimError, Rejection.MISSING_CLAIM),
        (InvalidSubjectError, Rejection.NO_SUBJECT),
        (jwt.ExpiredSignatureError, Rejection.EXPIRED),
        (jwt.ImmatureSignatureError, Rejection.NOT_YET_VALID),
        (jwt.InvalidIssuedAtError, Rejection.NOT_YET_VALID),
        (jwt.InvalidIssuerError, Rejection.WRONG_ISSUER),
        (jwt.InvalidAudienceError, Rejection.WRONG_AUDIENCE),
        (jwt.InvalidSignatureError, Rejection.BAD_SIGNATURE),
        (jwt.InvalidAlgorithmError, Rejection.ALGORITHM_NOT_ALLOWED),
        (jwt.InvalidKeyError, Rejection.BAD_SIGNATURE),
    ]
    for kind, rejection in table:
        if isinstance(error, kind):
            return rejection
    return Rejection.MALFORMED
