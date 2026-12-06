"""Sign a token for the example, as an identity provider would. NOT for production.

python make-token.py PRIVATE_KEY.pem viewer|launcher|editor|admin|nobody
"""

import sys
import time

import jwt

ISSUER = "https://idp.example.com"
AUDIENCE = "dagster-access-gate"

key_file, name = sys.argv[1], sys.argv[2]
now = int(time.time())
claims = {
    "iss": ISSUER,
    "aud": AUDIENCE,
    "sub": f"{name}@example.com",
    "email": f"{name}@example.com",
    "groups": ["marketing"] if name == "nobody" else [f"{name}s"],
    "iat": now,
    "exp": now + 600,
}
with open(key_file) as key:
    print(jwt.encode(claims, key.read(), algorithm="ES256"))
