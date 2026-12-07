"""An ALB, as far as the gate sees it: tokens in the form that the AWS documentation gives, and the endpoint of its public keys.

The form (https://docs.aws.amazon.com/elasticloadbalancing/latest/application/listener-authenticate-users.html): ES256, each
part base64url **with padding**, a header with `kid` (the shape of a UUID), `signer` (the ARN of the load balancer), `iss`,
`client` and `exp`, a payload of the claims of the UserInfo endpoint (no `aud`), and the public key as a PEM at
`https://public-keys.auth.elb.<region>.amazonaws.com/<kid>`.
"""

import base64
import json
import time
import uuid
from collections.abc import Callable
from typing import Any

import httpx
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from jwt.algorithms import ECAlgorithm

REGION = "us-east-1"
ARN = "arn:aws:elasticloadbalancing:us-east-1:123456789012:loadbalancer/app/dagster/50dc6c495c0c9188"
BASE = "https://public-keys.auth.elb.us-east-1.amazonaws.com"
ISSUER = "https://idp.example.com"


def b64(data: bytes) -> str:
    """base64url as an ALB writes it: the padding is kept."""
    return base64.urlsafe_b64encode(data).decode()


class FakeClock:
    def __init__(self, now: float = 1_000_000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


class Alb:
    """A load balancer that signs the claims of a user."""

    def __init__(self, arn: str = ARN, clock: Callable[[], float] = time.time) -> None:
        self.arn = arn
        self.clock = clock
        self.key = ec.generate_private_key(ec.SECP256R1())
        self.kid = str(uuid.uuid4())

    def pem(self) -> bytes:
        return self.key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )

    def header(self, **changes: Any) -> dict[str, Any]:
        """The header of the documentation, with `exp` in it. A change to None takes the field out."""
        base = {
            "typ": "JWT",
            "kid": self.kid,
            "alg": "ES256",
            "iss": ISSUER,
            "client": "client-id",
            "signer": self.arn,
            "exp": int(self.clock()) + 60,
        }
        return {k: v for k, v in (base | changes).items() if v is not None}

    def payload(self, **changes: Any) -> dict[str, Any]:
        """The claims of the UserInfo endpoint, with an `exp` (a real ALB may put it in the header only: see the tests)."""
        base = {
            "sub": "user-1",
            "name": "Alice",
            "email": "alice@example.com",
            "exp": int(self.clock()) + 60,
            "iss": ISSUER,
        }
        return {k: v for k, v in (base | changes).items() if v is not None}

    def token(
        self,
        payload: dict[str, Any] | None = None,
        header: dict[str, Any] | None = None,
        key: ec.EllipticCurvePrivateKey | None = None,
    ) -> str:
        header = self.header() if header is None else header
        payload = self.payload() if payload is None else payload
        signing = (
            f"{b64(json.dumps(header).encode())}.{b64(json.dumps(payload).encode())}"
        )
        # raw R || S, as JWS wants it; ECAlgorithm does the signing of PyJWT
        signature = ECAlgorithm(ECAlgorithm.SHA256).sign(
            signing.encode(), key or self.key
        )
        return f"{signing}.{b64(signature)}"


class KeyEndpoint:
    """The endpoint of the public keys, which keeps what was asked of it."""

    def __init__(self) -> None:
        self.keys: dict[str, bytes] = {}
        self.requests: list[httpx.Request] = []
        self.status: int | None = None  # answer this for every request
        self.body: bytes | None = None
        self.redirect_to: str | None = None
        self.fail = False

    def add(self, alb: Alb) -> None:
        self.keys[alb.kid] = alb.pem()

    @property
    def urls(self) -> list[str]:
        return [str(r.url) for r in self.requests]

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.fail:
            raise httpx.ConnectError("the endpoint is down", request=request)
        if self.redirect_to:
            return httpx.Response(302, headers={"Location": self.redirect_to})
        if self.status is not None:
            return httpx.Response(self.status, content=self.body or b"")
        kid = request.url.path.removeprefix("/")
        if kid not in self.keys:
            return httpx.Response(404, content=b"not found")
        return httpx.Response(
            200, content=self.body if self.body is not None else self.keys[kid]
        )

    def client(self) -> httpx.AsyncClient:
        # follow_redirects=False as the client of the gate, so that a redirect is seen, not followed
        return httpx.AsyncClient(
            transport=httpx.MockTransport(self.handler), follow_redirects=False
        )


def rsa_pem() -> bytes:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
