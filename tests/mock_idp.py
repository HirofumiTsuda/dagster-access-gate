"""A small identity provider for the tests: it signs tokens and serves its public keys."""

import base64
import hashlib
import hmac
import json
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import jwt
import uvicorn
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from jwt.algorithms import ECAlgorithm, RSAAlgorithm
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response
from starlette.routing import Route

ISSUER = "https://idp.example.com"
AUDIENCE = "dagster-access-gate"


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def claims(**changes: Any) -> dict[str, Any]:
    now = int(time.time())
    base = {
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": "user-1",
        "email": "alice@example.com",
        "iat": now,
        "exp": now + 300,
    }
    return {k: v for k, v in (base | changes).items() if v is not None}


class MockIdp:
    def __init__(self) -> None:
        self.ec_key = ec.generate_private_key(ec.SECP256R1())
        self.rsa_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self.other_key = ec.generate_private_key(ec.SECP256R1())
        self.fetches = 0
        self.fail = False
        self.extra_keys: list[dict[str, Any]] = []

    def public_jwk(self, which: str = "ec", kid: str | None = None) -> dict[str, Any]:
        if which == "ec":
            jwk = json.loads(ECAlgorithm.to_jwk(self.ec_key.public_key()))
            jwk.update(kid=kid or "ec-1", alg="ES256", use="sig")
        else:
            jwk = json.loads(RSAAlgorithm.to_jwk(self.rsa_key.public_key()))
            jwk.update(kid=kid or "rsa-1", alg="RS256", use="sig")
        return jwk

    def jwks(self) -> dict[str, Any]:
        return {
            "keys": [self.public_jwk("ec"), self.public_jwk("rsa"), *self.extra_keys]
        }

    def public_pem(self, which: str = "ec") -> bytes:
        key = self.ec_key if which == "ec" else self.rsa_key
        return key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )

    def token(
        self,
        payload: dict[str, Any] | None = None,
        *,
        which: str = "ec",
        kid: str | None = "default",
        signed_by: str | None = None,
        headers: dict[str, Any] | None = None,
    ) -> str:
        """A token signed by the key `which` (or by `signed_by`, to forge a signature that does not match its kid)."""
        alg = "ES256" if which == "ec" else "RS256"
        default_kid = "ec-1" if which == "ec" else "rsa-1"
        header = dict(headers or {})
        if kid is not None:
            header["kid"] = default_kid if kid == "default" else kid
        signer: Any = {"ec": self.ec_key, "rsa": self.rsa_key, "other": self.other_key}[
            signed_by or which
        ]
        return jwt.encode(
            payload if payload is not None else claims(),
            signer,
            algorithm=alg,
            headers=header,
        )

    def unsigned_token(self, payload: dict[str, Any] | None = None) -> str:
        header = b64(json.dumps({"alg": "none", "typ": "JWT"}).encode())
        body = b64(json.dumps(payload if payload is not None else claims()).encode())
        return f"{header}.{body}."

    def hmac_token(
        self,
        payload: dict[str, Any] | None = None,
        *,
        secret: bytes,
        alg: str = "HS256",
        kid: str = "ec-1",
    ) -> str:
        """The key-confusion attack: a token signed with HMAC, using a public key as the secret."""
        header = b64(json.dumps({"alg": alg, "typ": "JWT", "kid": kid}).encode())
        body = b64(json.dumps(payload if payload is not None else claims()).encode())
        digest = {
            "HS256": hashlib.sha256,
            "HS384": hashlib.sha384,
            "HS512": hashlib.sha512,
        }[alg]
        signature = hmac.new(secret, f"{header}.{body}".encode(), digest).digest()
        return f"{header}.{body}.{b64(signature)}"

    @contextmanager
    def serve(self) -> Iterator[str]:
        async def keys(request: Request) -> Response:
            self.fetches += 1
            if self.fail:
                return PlainTextResponse("down", status_code=503)
            return JSONResponse(self.jwks())

        async def garbage(request: Request) -> Response:
            self.fetches += 1
            return PlainTextResponse("this is not a key set")

        app = Starlette(
            routes=[Route("/jwks.json", keys), Route("/garbage.json", garbage)]
        )
        server = uvicorn.Server(
            uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning")
        )
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        deadline = time.monotonic() + 10
        while not server.started:
            assert time.monotonic() < deadline, "the mock IdP did not start"
            time.sleep(0.01)
        port = server.servers[0].sockets[0].getsockname()[1]
        try:
            yield f"http://127.0.0.1:{port}"
        finally:
            server.should_exit = True
            thread.join(timeout=10)
