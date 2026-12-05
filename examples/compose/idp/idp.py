"""A mock identity provider, to try the gate. It gives a token to anybody who asks: NOT for production.

GET /token/<name> answers a signed token for <name>@example.com in the group <name>s, for example
/token/launcher is a user in the group `launchers`. /token/nobody is in a group that has no role.
"""

import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

ISSUER = "https://idp.example.com"
AUDIENCE = "dagster-access-gate"
KEYS = Path("/keys")

key = ec.generate_private_key(ec.SECP256R1())
public = KEYS / "public.pem"
public.write_bytes(
    key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
)
public.chmod(0o644)


def token_for(name: str) -> str:
    now = int(time.time())
    groups = ["marketing"] if name == "nobody" else [f"{name}s"]
    claims = {
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": f"{name}@example.com",
        "email": f"{name}@example.com",
        "groups": groups,
        "iat": now,
        "exp": now + 600,
    }
    return jwt.encode(claims, key, algorithm="ES256")


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path == "/health":
            body = b"ok"
        elif self.path.startswith("/token/") and self.path[7:].isalpha():
            body = token_for(self.path[7:]).encode()
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        pass


ThreadingHTTPServer(("0.0.0.0", 9000), Handler).serve_forever()  # noqa: S104 - it is an example in a container
