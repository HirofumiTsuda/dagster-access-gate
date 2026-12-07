"""The identity that an ALB gives a request: `x-amzn-oidc-data`, a JWT that the load balancer signs.

What the AWS documentation asks (listener-authenticate-users): check the signature, and that the `signer` in the header is the
ARN of the load balancer, and only then take the claims. The public key is a PEM at
`https://public-keys.auth.elb.<region>.amazonaws.com/<kid>`; the `kid` becomes part of that URL, so it is checked to be the shape
of a UUID before it is used, and the `signer` is checked before the key is fetched, so that a token that is not from this load
balancer costs nothing. Not verified against a real ALB: where `exp` is (the header, or the payload), so both are read.
"""

import asyncio
import json
import re
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Final
from urllib.parse import urlsplit

import httpx
import jwt
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from starlette.datastructures import Headers

from dagster_access_gate.identity import (
    LOOPBACK_HOSTS,
    MAX_TOKEN_LENGTH,
    Identity,
    KeysUnavailable,
    Rejected,
    Rejection,
    identity_from,
)

ALB_HEADER: Final = "x-amzn-oidc-data"
# Not signed, so never what says who a request is; they are only kept from the webserver.
LEGACY_HEADERS: Final = ("x-amzn-oidc-accesstoken", "x-amzn-oidc-identity")
ALGORITHM: Final = "ES256"
MAX_KEY_RESPONSE: Final = 4096
MAX_CACHED_KEYS: Final = 256

ARN_PATTERN: Final = re.compile(
    r"arn:aws:elasticloadbalancing:(?P<region>[a-z]{2}(?:-[a-z]+)+-[0-9]+):[0-9]{12}"
    r":loadbalancer/app/[A-Za-z0-9-]{1,32}/[0-9a-f]{16}"
)
KID_PATTERN: Final = re.compile(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")


@dataclass(frozen=True)
class AlbArn:
    arn: str
    region: str


def parse_alb_arn(value: str) -> AlbArn:
    match = ARN_PATTERN.fullmatch(value)
    if match is None:
        raise ValueError(
            "not the ARN of an application load balancer in the aws partition "
            "(arn:aws:elasticloadbalancing:<region>:<account>:loadbalancer/app/<name>/<id>)"
        )
    return AlbArn(value, match["region"])


def keys_url_for(region: str) -> str:
    return f"https://public-keys.auth.elb.{region}.amazonaws.com"


class AlbKeys:
    """The public keys of the ALBs of a region, fetched by `kid`, and kept.

    A key is taken again after `max_age`; if that fails the key that is held goes on working. A `kid` that the endpoint does not
    know is not asked for again for `unknown_ttl`, and at most `max_fetches` requests are made in `window`, so that tokens with
    `kid`s made up by an attacker cannot make the gate fetch without end.
    """

    def __init__(
        self,
        base_url: str,
        client: httpx.AsyncClient,
        *,
        max_age: float = 3600.0,
        unknown_ttl: float = 30.0,
        max_fetches: int = 10,
        window: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        parts = urlsplit(base_url)
        if (
            parts.scheme != "https"
            and not (parts.scheme == "http" and parts.hostname in LOOPBACK_HOSTS)
        ) or not parts.netloc:
            raise ValueError(
                "the URL of the keys must be https (http only on the loopback)"
            )
        self._base = base_url.rstrip("/")
        self._client = client
        self._max_age = max_age
        self._unknown_ttl = unknown_ttl
        self._max_fetches = max_fetches
        self._window = window
        self._clock = clock
        self._keys: dict[str, tuple[ec.EllipticCurvePublicKey, float]] = {}
        self._unknown: dict[str, float] = {}
        self._fetches: deque[float] = deque()
        self._lock = asyncio.Lock()

    async def key_for(self, kid: str) -> ec.EllipticCurvePublicKey | None:
        """The key, None if the endpoint does not know the `kid`. `kid` must be the shape of a UUID."""
        if KID_PATTERN.fullmatch(kid) is None:
            raise ValueError("not a key id")
        now = self._clock()
        held = self._keys.get(kid)
        if held is not None and now - held[1] < self._max_age:
            return held[0]
        async with self._lock:
            now = self._clock()
            held = self._keys.get(kid)
            if held is not None and now - held[1] < self._max_age:
                return held[0]
            if held is None and now - self._unknown.get(kid, -1e18) < self._unknown_ttl:
                return None
            try:
                key = await self._fetch(kid, now)
            except KeysUnavailable:
                if held is not None:
                    return held[0]
                raise
            if key is None:
                self._remember_unknown(kid, now)
                self._keys.pop(kid, None)
                return None
            self._remember(kid, key, now)
            return key

    async def _fetch(self, kid: str, now: float) -> ec.EllipticCurvePublicKey | None:
        while self._fetches and now - self._fetches[0] >= self._window:
            self._fetches.popleft()
        if len(self._fetches) >= self._max_fetches:
            raise KeysUnavailable("too many fetches of keys just now")
        self._fetches.append(now)
        try:
            # No redirect: an endpoint that sends the gate somewhere else is not trusted.
            response = await self._client.get(
                f"{self._base}/{kid}", follow_redirects=False
            )
        except httpx.HTTPError as error:
            raise KeysUnavailable(str(error)) from error
        if response.status_code == httpx.codes.NOT_FOUND:
            return None
        if (
            response.status_code != httpx.codes.OK
            or len(response.content) > MAX_KEY_RESPONSE
        ):
            raise KeysUnavailable(f"the keys answered {response.status_code}")
        try:
            key = serialization.load_pem_public_key(response.content)
        except (ValueError, UnsupportedAlgorithm) as error:
            raise KeysUnavailable("the key is not a PEM public key") from error
        if (
            not isinstance(key, ec.EllipticCurvePublicKey)
            or key.curve.name != ec.SECP256R1.name
        ):
            raise KeysUnavailable("the key is not a P-256 key")
        return key

    def _remember(self, kid: str, key: ec.EllipticCurvePublicKey, now: float) -> None:
        if kid not in self._keys and len(self._keys) >= MAX_CACHED_KEYS:
            oldest = min(self._keys, key=lambda k: self._keys[k][1])
            del self._keys[oldest]
        self._keys[kid] = (key, now)

    def _remember_unknown(self, kid: str, now: float) -> None:
        if len(self._unknown) >= MAX_CACHED_KEYS:
            self._unknown = {
                k: t for k, t in self._unknown.items() if now - t < self._unknown_ttl
            }
            if len(self._unknown) >= MAX_CACHED_KEYS:
                self._unknown.pop(min(self._unknown, key=lambda k: self._unknown[k]))
        self._unknown[kid] = now


class AlbAuthenticator:
    credential_headers = frozenset({ALB_HEADER, *LEGACY_HEADERS})

    def __init__(
        self,
        keys: AlbKeys,
        arn: str,
        *,
        subject_claim: str = "sub",
        email_claim: str = "email",
        groups_claim: str | None = None,
        leeway: float = 30.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._keys = keys
        self._arn = arn
        self._subject_claim = subject_claim
        self._email_claim = email_claim
        self._groups_claim = groups_claim
        self._leeway = leeway
        self._clock = clock

    async def identify(self, headers: Headers) -> Identity | Rejected:
        values = headers.getlist(ALB_HEADER)
        if len(values) > 1:
            # Which of two headers counts is not something to guess.
            return Rejected(Rejection.MALFORMED)
        token = values[0].strip() if values else ""
        if not token:
            return Rejected(Rejection.NO_TOKEN)
        if len(token) > MAX_TOKEN_LENGTH:
            return Rejected(Rejection.MALFORMED)
        try:
            header = jwt.get_unverified_header(token)
        except (jwt.PyJWTError, ValueError, UnicodeError):
            return Rejected(Rejection.MALFORMED)
        if header.get("alg") != ALGORITHM:
            return Rejected(Rejection.ALGORITHM_NOT_ALLOWED)
        signer = header.get("signer")
        if not isinstance(signer, str) or signer != self._arn:
            return Rejected(Rejection.WRONG_SIGNER)
        kid = header.get("kid")
        if not isinstance(kid, str) or KID_PATTERN.fullmatch(kid) is None:
            return Rejected(Rejection.MALFORMED)
        try:
            key = await self._keys.key_for(kid)
        except KeysUnavailable:
            return Rejected(Rejection.KEYS_UNAVAILABLE)
        if key is None:
            return Rejected(Rejection.UNKNOWN_KEY)
        try:
            decoded = jwt.api_jws.decode_complete(token, key, algorithms=[ALGORITHM])
            payload = json.loads(decoded["payload"])
        except jwt.InvalidSignatureError:
            return Rejected(Rejection.BAD_SIGNATURE)
        except (jwt.PyJWTError, ValueError, UnicodeError):
            return Rejected(Rejection.MALFORMED)
        if not isinstance(payload, dict):
            return Rejected(Rejection.MALFORMED)
        expired = self._check_exp(header, payload)
        if expired is not None:
            return Rejected(expired)
        return identity_from(
            payload, self._subject_claim, self._email_claim, self._groups_claim
        )

    def _check_exp(
        self, header: dict[str, Any], payload: dict[str, Any]
    ) -> Rejection | None:
        # The documentation puts `exp` in the header, some implementations read it from the payload: the earlier counts.
        found = [c["exp"] for c in (header, payload) if "exp" in c]
        if not found:
            return Rejection.MISSING_CLAIM
        if not all(
            isinstance(e, int | float) and not isinstance(e, bool) for e in found
        ):
            return Rejection.MALFORMED
        if self._clock() > min(found) + self._leeway:
            return Rejection.EXPIRED
        return None
