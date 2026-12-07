"""Whether a browser must ask before it sends a request (the CORS preflight).

A page on another site can make a browser send a `GET`, or a `POST` of `text/plain`, `application/x-www-form-urlencoded` or
`multipart/form-data` (or of no type), with the cookies that the login in front of the gate has set, and with no preflight.
Dagster runs a mutation sent that way. A `POST` of `application/json` or `application/graphql` needs a preflight, which a page
on another site does not pass. So a mutation must come in one of those two.

The type is compared as a whole, never searched for the words: Dagster takes `text/plain; x=application/json` for JSON (it
looks for `application/json` in the header), and a browser takes it for `text/plain`.
"""

from typing import Final

from starlette.requests import Request

NEEDS_A_PREFLIGHT: Final = frozenset({"application/json", "application/graphql"})


def needs_a_preflight(request: Request) -> bool:
    if request.method != "POST":
        return False
    essence = request.headers.get("content-type", "").split(";", 1)[0]
    return essence.strip().lower() in NEEDS_A_PREFLIGHT
