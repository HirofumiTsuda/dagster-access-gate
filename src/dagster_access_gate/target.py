from collections.abc import MutableMapping
from typing import Any


def raw_path(scope: MutableMapping[str, Any]) -> bytes:
    return scope.get("raw_path") or scope["path"].encode()


def is_ascii_target(scope: MutableMapping[str, Any]) -> bool:
    # A target with bytes outside ASCII is not a valid URL. httpx cannot send it as
    # it came, and a %XX rewrite would be read by the server as another string than
    # the one the gate read. Refusing it leaves no difference to exploit.
    return raw_path(scope).isascii() and scope["query_string"].isascii()
