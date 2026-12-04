from starlette.datastructures import Headers

from dagster_access_gate.identity import Identity, Rejected


class FixedAuthenticator:
    """Answers the same for every request: an identity, or a refusal."""

    credential_headers = frozenset({"authorization"})

    def __init__(self, result: Identity | Rejected | None = None) -> None:
        self.result = result or Identity("test-user", "test@example.com")
        self.seen: list[Headers] = []

    async def identify(self, headers: Headers) -> Identity | Rejected:
        self.seen.append(headers)
        return self.result


ALLOW_ALL = FixedAuthenticator()
