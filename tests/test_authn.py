from pathlib import Path

import httpx
import pytest
from mock_idp import AUDIENCE, ISSUER, MockIdp
from starlette.datastructures import Headers

from dagster_access_gate.authn import JwtAuthenticator, build_authenticator
from dagster_access_gate.identity import (
    Identity,
    JwtVerifier,
    Rejected,
    Rejection,
    StaticKeys,
)
from dagster_access_gate.jwt_settings import JwtSettings
from dagster_access_gate.settings_error import SettingsError


@pytest.fixture(scope="module")
def idp() -> MockIdp:
    return MockIdp()


def authenticator(idp: MockIdp, header: str = "Authorization") -> JwtAuthenticator:
    verifier = JwtVerifier(
        StaticKeys.from_jwks(idp.jwks()), issuers=[ISSUER], audiences=[AUDIENCE]
    )
    return JwtAuthenticator(verifier, header)


async def test_a_bearer_token_in_the_authorization_header_gives_the_identity(
    idp: MockIdp,
) -> None:
    result = await authenticator(idp).identify(
        Headers({"Authorization": f"Bearer {idp.token()}"})
    )

    assert result == Identity("user-1", "alice@example.com")


@pytest.mark.parametrize("prefix", ["Bearer ", "bearer ", "BEARER ", "Bearer   "])
async def test_the_bearer_prefix_is_matched_without_regard_to_case(
    idp: MockIdp, prefix: str
) -> None:
    result = await authenticator(idp).identify(
        Headers({"Authorization": prefix + idp.token()})
    )

    assert isinstance(result, Identity)


async def test_a_token_with_no_prefix_is_taken_as_it_is(idp: MockIdp) -> None:
    result = await authenticator(idp, "X-Goog-IAP-JWT-Assertion").identify(
        Headers({"x-goog-iap-jwt-assertion": idp.token()})
    )

    assert isinstance(result, Identity)


async def test_the_name_of_the_header_is_matched_without_regard_to_case(
    idp: MockIdp,
) -> None:
    result = await authenticator(idp, "Cf-Access-Jwt-Assertion").identify(
        Headers({"CF-ACCESS-JWT-ASSERTION": idp.token()})
    )

    assert isinstance(result, Identity)


@pytest.mark.parametrize("value", [None, "", "   ", "Bearer", "Bearer ", "Bearer    "])
async def test_no_token_is_refused_as_no_token(idp: MockIdp, value: str | None) -> None:
    headers = Headers({"Authorization": value} if value is not None else {})

    assert await authenticator(idp).identify(headers) == Rejected(Rejection.NO_TOKEN)


async def test_a_token_in_another_header_is_not_looked_at(idp: MockIdp) -> None:
    headers = Headers({"X-Token": idp.token(), "Cookie": f"token={idp.token()}"})

    assert await authenticator(idp).identify(headers) == Rejected(Rejection.NO_TOKEN)


async def test_two_headers_of_the_same_name_are_refused_because_it_is_not_clear_which_one_counts(
    idp: MockIdp,
) -> None:
    headers = Headers(
        raw=[
            (b"authorization", f"Bearer {idp.token()}".encode()),
            (b"authorization", b"Bearer other"),
        ]
    )

    assert await authenticator(idp).identify(headers) == Rejected(Rejection.MALFORMED)


async def test_a_value_that_is_not_a_token_is_refused(idp: MockIdp) -> None:
    result = await authenticator(idp).identify(
        Headers({"Authorization": "Basic YWxpY2U6cGFzc3dvcmQ="})
    )

    assert isinstance(result, Rejected)


async def test_the_reason_of_the_verifier_is_passed_on(idp: MockIdp) -> None:
    result = await authenticator(idp).identify(
        Headers({"Authorization": f"Bearer {idp.token(signed_by='other')}"})
    )

    assert result == Rejected(Rejection.BAD_SIGNATURE)


def test_the_header_that_carries_the_credential_is_named_so_that_it_is_not_passed_on(
    idp: MockIdp,
) -> None:
    assert authenticator(
        idp, "X-Goog-IAP-JWT-Assertion"
    ).credential_headers == frozenset({"x-goog-iap-jwt-assertion"})


def settings(**changes: object) -> JwtSettings:
    base: dict[str, object] = {
        "header": "Authorization",
        "jwks_url": None,
        "key_file": None,
        "issuers": (ISSUER,),
        "audiences": (AUDIENCE,),
        "algorithms": ("ES256", "RS256"),
        "leeway": 30.0,
        "subject_claim": "sub",
        "email_claim": "email",
        "groups_claim": None,
    }
    return JwtSettings(**(base | changes))  # type: ignore[arg-type]


async def test_an_authenticator_is_built_from_a_key_file(
    idp: MockIdp, tmp_path: Path
) -> None:
    path = tmp_path / "key.pem"
    path.write_bytes(idp.public_pem("ec"))
    built = build_authenticator(settings(key_file=str(path)), httpx.AsyncClient())

    result = await built.identify(
        Headers({"Authorization": f"Bearer {idp.token(kid=None)}"})
    )

    assert isinstance(result, Identity)


async def test_an_authenticator_is_built_from_a_url(idp: MockIdp) -> None:
    with idp.serve() as url:
        async with httpx.AsyncClient() as client:
            built = build_authenticator(settings(jwks_url=f"{url}/jwks.json"), client)
            result = await built.identify(
                Headers({"Authorization": f"Bearer {idp.token()}"})
            )

    assert isinstance(result, Identity)


def test_a_key_file_that_is_not_there_stops_the_start(tmp_path: Path) -> None:
    with pytest.raises(SettingsError, match="KEY_FILE"):
        build_authenticator(
            settings(key_file=str(tmp_path / "nothing.pem")), httpx.AsyncClient()
        )


def test_a_key_file_that_holds_no_key_stops_the_start(tmp_path: Path) -> None:
    path = tmp_path / "key.pem"
    path.write_text("hello")

    with pytest.raises(SettingsError, match="KEY_FILE"):
        build_authenticator(settings(key_file=str(path)), httpx.AsyncClient())


def test_a_private_key_in_the_key_file_stops_the_start(
    idp: MockIdp, tmp_path: Path
) -> None:
    from cryptography.hazmat.primitives import serialization

    path = tmp_path / "private.pem"
    path.write_bytes(
        idp.ec_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )

    with pytest.raises(SettingsError, match="private"):
        build_authenticator(settings(key_file=str(path)), httpx.AsyncClient())


def test_settings_that_the_verifier_refuses_stop_the_start(
    idp: MockIdp, tmp_path: Path
) -> None:
    path = tmp_path / "key.pem"
    path.write_bytes(idp.public_pem("ec"))

    with pytest.raises(SettingsError, match="algorithm"):
        build_authenticator(
            settings(key_file=str(path), algorithms=("HS256",)), httpx.AsyncClient()
        )
