import json
import time
from pathlib import Path

import httpx
import pytest
from mock_idp import AUDIENCE, ISSUER, MockIdp, b64, claims

from dagster_access_gate.identity import (
    Identity,
    JwtVerifier,
    KeysUnavailable,
    Rejected,
    Rejection,
    StaticKeys,
    UrlKeys,
    load_key_file,
)


@pytest.fixture(scope="module")
def idp() -> MockIdp:
    return MockIdp()


def verifier(idp: MockIdp, **kwargs: object) -> JwtVerifier:
    options: dict[str, object] = {"issuers": [ISSUER], "audiences": [AUDIENCE]} | kwargs
    return JwtVerifier(StaticKeys.from_jwks(idp.jwks()), **options)  # type: ignore[arg-type]


async def reason(idp: MockIdp, token: str, **kwargs: object) -> Rejection:
    result = await verifier(idp, **kwargs).verify(token)
    assert isinstance(result, Rejected), f"the token was accepted: {result}"
    return result.reason


async def test_a_good_es256_token_gives_the_identity(idp: MockIdp) -> None:
    result = await verifier(idp).verify(idp.token())

    assert result == Identity(subject="user-1", email="alice@example.com")


async def test_a_good_rs256_token_gives_the_identity(idp: MockIdp) -> None:
    result = await verifier(idp).verify(idp.token(which="rsa"))

    assert result == Identity(subject="user-1", email="alice@example.com")


async def test_the_names_of_the_claims_are_settings(idp: MockIdp) -> None:
    payload = claims(
        oid="object-9", preferred_username="bob@example.com", roles=["admin", "viewer"]
    )

    result = await verifier(
        idp, subject_claim="oid", email_claim="preferred_username", groups_claim="roles"
    ).verify(idp.token(payload))

    assert result == Identity("object-9", "bob@example.com", ("admin", "viewer"))


async def test_a_token_with_no_email_is_still_an_identity(idp: MockIdp) -> None:
    result = await verifier(idp).verify(idp.token(claims(email=None)))

    assert result == Identity("user-1", None)


@pytest.mark.parametrize("value", [5, ["a"], {"a": 1}, True, ""])
async def test_an_email_that_is_not_a_string_is_left_out(
    idp: MockIdp, value: object
) -> None:
    result = await verifier(idp).verify(idp.token(claims(email=value)))

    assert isinstance(result, Identity) and result.email is None


async def test_groups_that_are_not_a_list_of_strings_are_left_out(idp: MockIdp) -> None:
    for bad in ("admin", 5, {"a": 1}, [1, 2]):
        result = await verifier(idp, groups_claim="groups").verify(
            idp.token(claims(groups=bad))
        )
        assert isinstance(result, Identity) and result.groups == (), bad


@pytest.mark.parametrize("value", [None, "", 5, ["a"], {"a": 1}])
async def test_a_token_with_no_usable_subject_is_refused(
    idp: MockIdp, value: object
) -> None:
    token = idp.token(claims(sub=value))

    assert await reason(idp, token) is Rejection.NO_SUBJECT


async def test_a_token_signed_by_another_key_is_refused(idp: MockIdp) -> None:
    assert await reason(idp, idp.token(signed_by="other")) is Rejection.BAD_SIGNATURE


async def test_a_payload_that_was_changed_after_signing_is_refused(
    idp: MockIdp,
) -> None:
    header, _, signature = idp.token().split(".")
    forged = b64(json.dumps(claims(sub="admin")).encode())

    assert (
        await reason(idp, f"{header}.{forged}.{signature}") is Rejection.BAD_SIGNATURE
    )


async def test_an_expired_token_is_refused(idp: MockIdp) -> None:
    token = idp.token(claims(exp=int(time.time()) - 3600))

    assert await reason(idp, token) is Rejection.EXPIRED


async def test_a_token_that_just_expired_is_accepted_within_the_leeway_and_not_beyond(
    idp: MockIdp,
) -> None:
    token = idp.token(claims(exp=int(time.time()) - 10))

    assert isinstance(await verifier(idp, leeway=30).verify(token), Identity)
    assert await reason(idp, token, leeway=5) is Rejection.EXPIRED


async def test_a_token_that_is_not_valid_yet_is_refused(idp: MockIdp) -> None:
    token = idp.token(claims(nbf=int(time.time()) + 3600))

    assert await reason(idp, token) is Rejection.NOT_YET_VALID


async def test_a_token_with_no_expiry_is_refused(idp: MockIdp) -> None:
    assert await reason(idp, idp.token(claims(exp=None))) is Rejection.MISSING_CLAIM


async def test_a_token_from_another_issuer_is_refused(idp: MockIdp) -> None:
    assert (
        await reason(idp, idp.token(claims(iss="https://evil.example.com")))
        is Rejection.WRONG_ISSUER
    )


async def test_a_token_with_no_issuer_is_refused(idp: MockIdp) -> None:
    assert await reason(idp, idp.token(claims(iss=None))) is Rejection.MISSING_CLAIM


async def test_any_of_the_accepted_issuers_will_do(idp: MockIdp) -> None:
    other = "https://login.example.net/v2.0"
    token = idp.token(claims(iss=other))

    assert isinstance(
        await verifier(idp, issuers=[ISSUER, other]).verify(token), Identity
    )


async def test_a_token_for_another_audience_is_refused(idp: MockIdp) -> None:
    assert (
        await reason(idp, idp.token(claims(aud="another-app")))
        is Rejection.WRONG_AUDIENCE
    )


async def test_a_token_with_no_audience_is_refused(idp: MockIdp) -> None:
    assert await reason(idp, idp.token(claims(aud=None))) is Rejection.MISSING_CLAIM


async def test_the_audience_may_be_a_list_that_holds_an_accepted_one(
    idp: MockIdp,
) -> None:
    token = idp.token(claims(aud=["another-app", AUDIENCE]))

    assert isinstance(await verifier(idp).verify(token), Identity)


async def test_any_of_the_accepted_audiences_will_do(idp: MockIdp) -> None:
    token = idp.token(claims(aud="api://dagster"))

    assert isinstance(
        await verifier(idp, audiences=[AUDIENCE, "api://dagster"]).verify(token),
        Identity,
    )


async def test_a_token_with_alg_none_is_refused(idp: MockIdp) -> None:
    assert await reason(idp, idp.unsigned_token()) is Rejection.ALGORITHM_NOT_ALLOWED


@pytest.mark.parametrize("alg", ["HS256", "HS384", "HS512"])
async def test_a_hmac_token_signed_with_the_public_key_is_refused(
    idp: MockIdp, alg: str
) -> None:
    # The key-confusion attack: the public key, which anyone can read, used as an HMAC secret.
    for secret in (idp.public_pem("ec"), idp.public_pem("rsa")):
        assert (
            await reason(idp, idp.hmac_token(secret=secret, alg=alg))
            is Rejection.ALGORITHM_NOT_ALLOWED
        )


async def test_an_algorithm_that_is_not_in_the_list_is_refused_even_with_a_good_signature(
    idp: MockIdp,
) -> None:
    assert (
        await reason(idp, idp.token(which="rsa"), algorithms=["ES256"])
        is Rejection.ALGORITHM_NOT_ALLOWED
    )


@pytest.mark.parametrize(
    "algorithms", [["none"], ["HS256"], ["ES256", "HS512"], ["NONE"], ["hs256"], []]
)
def test_a_list_of_algorithms_with_none_or_hmac_or_nothing_is_refused_at_the_start(
    idp: MockIdp, algorithms: list[str]
) -> None:
    with pytest.raises(ValueError, match="algorithm"):
        verifier(idp, algorithms=algorithms)


@pytest.mark.parametrize(
    "kwargs",
    [{"issuers": []}, {"audiences": []}, {"issuers": [""]}, {"audiences": [""]}],
)
def test_a_verifier_with_no_issuer_or_no_audience_is_refused_at_the_start(
    idp: MockIdp, kwargs: dict
) -> None:
    with pytest.raises(ValueError, match="issuer|audience"):
        verifier(idp, **kwargs)


@pytest.mark.parametrize(
    "token",
    [
        "",
        " ",
        "a",
        "a.b",
        "a.b.c",
        "not a token at all",
        "....",
        "x" * 100_000,
        "\x00\x00",
        "e30.e30.e30",
    ],
)
async def test_a_token_that_is_not_a_jwt_is_refused_and_does_not_break_the_verifier(
    idp: MockIdp, token: str
) -> None:
    result = await verifier(idp).verify(token)

    assert isinstance(result, Rejected)


async def test_a_token_with_a_kid_that_is_not_known_is_refused(idp: MockIdp) -> None:
    assert await reason(idp, idp.token(kid="nobody-knows-me")) is Rejection.UNKNOWN_KEY


async def test_a_token_with_no_kid_is_tried_against_the_one_key_there_is() -> None:
    idp = MockIdp()
    only_one = JwtVerifier(
        StaticKeys.from_jwks({"keys": [idp.public_jwk("ec")]}),
        issuers=[ISSUER],
        audiences=[AUDIENCE],
    )

    assert isinstance(await only_one.verify(idp.token(kid=None)), Identity)


async def test_a_token_with_no_kid_is_refused_when_there_are_several_keys(
    idp: MockIdp,
) -> None:
    assert await reason(idp, idp.token(kid=None)) is Rejection.UNKNOWN_KEY


async def test_the_urls_in_the_header_of_a_token_are_never_followed(
    idp: MockIdp,
) -> None:
    token = idp.token(
        headers={
            "jku": "http://169.254.169.254/keys.json",
            "x5u": "http://evil.example.com/cert",
            "jwk": idp.public_jwk("ec"),
        }
    )

    assert isinstance(await verifier(idp).verify(token), Identity), (
        "the token is good: the extra headers change nothing"
    )
    forged = idp.token(
        signed_by="other",
        headers={
            "jwk": idp.public_jwk("ec"),
            "jku": "http://evil.example.com/keys.json",
        },
    )
    assert await reason(idp, forged) is Rejection.BAD_SIGNATURE


async def test_the_keys_can_be_read_from_a_jwks_file(
    idp: MockIdp, tmp_path: Path
) -> None:
    path = tmp_path / "keys.json"
    path.write_text(json.dumps(idp.jwks()))

    result = await JwtVerifier(
        load_key_file(path), issuers=[ISSUER], audiences=[AUDIENCE]
    ).verify(idp.token())

    assert isinstance(result, Identity)


async def test_the_key_can_be_read_from_a_pem_file(
    idp: MockIdp, tmp_path: Path
) -> None:
    path = tmp_path / "key.pem"
    path.write_bytes(idp.public_pem("ec"))

    verifier_ = JwtVerifier(load_key_file(path), issuers=[ISSUER], audiences=[AUDIENCE])

    assert isinstance(await verifier_.verify(idp.token(kid=None)), Identity)
    assert isinstance(await verifier_.verify(idp.token()), Identity), (
        "a kid in the token does not matter for a single key"
    )
    assert isinstance(await verifier_.verify(idp.token(signed_by="other")), Rejected)


def test_a_key_file_that_is_neither_jwks_nor_pem_is_refused_at_the_start(
    tmp_path: Path,
) -> None:
    path = tmp_path / "keys.txt"
    path.write_text("hello")

    with pytest.raises(ValueError, match="key"):
        load_key_file(path)


def test_a_private_key_in_the_file_is_refused_at_the_start(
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

    with pytest.raises(ValueError, match="private"):
        load_key_file(path)


def url_verifier(url: str, client: httpx.AsyncClient, **keys: object) -> JwtVerifier:
    source = UrlKeys(f"{url}/jwks.json", client, **keys)  # type: ignore[arg-type]
    return JwtVerifier(source, issuers=[ISSUER], audiences=[AUDIENCE])


async def test_the_keys_are_fetched_from_a_url_once_for_many_tokens() -> None:
    idp = MockIdp()
    with idp.serve() as url:
        async with httpx.AsyncClient() as client:
            checker = url_verifier(url, client)
            results = [await checker.verify(idp.token()) for _ in range(30)]
            rsa_result = await checker.verify(idp.token(which="rsa"))

    assert all(isinstance(r, Identity) for r in [*results, rsa_result])
    assert idp.fetches == 1


async def test_an_unknown_kid_does_not_make_the_gate_fetch_the_keys_on_every_request() -> (
    None
):
    idp = MockIdp()
    clock = [1000.0]
    with idp.serve() as url:
        async with httpx.AsyncClient() as client:
            checker = url_verifier(
                url, client, min_refresh_interval=60, clock=lambda: clock[0]
            )
            await checker.verify(idp.token())
            assert idp.fetches == 1
            for _ in range(200):
                result = await checker.verify(idp.token(kid="attacker-chosen"))
                assert (
                    isinstance(result, Rejected)
                    and result.reason is Rejection.UNKNOWN_KEY
                )

    assert idp.fetches == 1, (
        "within the interval, an unknown kid is answered from what is known"
    )


async def test_an_unknown_kid_is_looked_up_again_once_the_interval_has_passed() -> None:
    idp = MockIdp()
    clock = [1000.0]
    with idp.serve() as url:
        async with httpx.AsyncClient() as client:
            checker = url_verifier(
                url, client, min_refresh_interval=60, clock=lambda: clock[0]
            )
            await checker.verify(idp.token())
            clock[0] += 61
            await checker.verify(idp.token(kid="attacker-chosen"))
            first = idp.fetches
            await checker.verify(idp.token(kid="attacker-chosen"))

    assert first == 2
    assert idp.fetches == 2, "and then not again within the next interval"


async def test_a_key_that_the_idp_added_is_accepted_after_the_interval() -> None:
    idp = MockIdp()
    clock = [1000.0]
    with idp.serve() as url:
        async with httpx.AsyncClient() as client:
            checker = url_verifier(
                url, client, min_refresh_interval=60, clock=lambda: clock[0]
            )
            await checker.verify(idp.token())
            idp.extra_keys.append(idp.public_jwk("ec", kid="rotated"))
            too_soon = await checker.verify(idp.token(kid="rotated"))
            clock[0] += 61
            later = await checker.verify(idp.token(kid="rotated"))

    assert isinstance(too_soon, Rejected)
    assert isinstance(later, Identity)


async def test_a_key_that_the_idp_took_away_stops_being_accepted_after_the_keys_are_refreshed() -> (
    None
):
    idp = MockIdp()
    clock = [1000.0]
    with idp.serve() as url:
        async with httpx.AsyncClient() as client:
            checker = url_verifier(
                url,
                client,
                min_refresh_interval=60,
                max_age=3600,
                clock=lambda: clock[0],
            )
            assert isinstance(await checker.verify(idp.token(which="rsa")), Identity)
            idp.extra_keys.clear()
            original = idp.jwks
            idp.jwks = lambda: {"keys": [idp.public_jwk("ec")]}  # type: ignore[method-assign]
            clock[0] += 3601
            result = await checker.verify(idp.token(which="rsa"))
            idp.jwks = original  # type: ignore[method-assign]

    assert isinstance(result, Rejected)
    assert result.reason is Rejection.UNKNOWN_KEY


async def test_many_requests_at_once_with_an_unknown_kid_fetch_the_keys_once() -> None:
    import asyncio

    idp = MockIdp()
    with idp.serve() as url:
        async with httpx.AsyncClient() as client:
            checker = url_verifier(url, client)
            results = await asyncio.gather(
                *(checker.verify(idp.token()) for _ in range(50))
            )

    assert all(isinstance(r, Identity) for r in results)
    assert idp.fetches == 1


async def test_keys_that_cannot_be_fetched_are_refused_and_do_not_raise() -> None:
    idp = MockIdp()
    idp.fail = True
    with idp.serve() as url:
        async with httpx.AsyncClient() as client:
            result = await url_verifier(url, client).verify(idp.token())

    assert result == Rejected(Rejection.KEYS_UNAVAILABLE)


async def test_an_url_that_cannot_be_reached_is_keys_unavailable() -> None:
    from fake_upstream import unused_url

    async with httpx.AsyncClient(timeout=2) as client:
        result = await url_verifier(unused_url(), client).verify(MockIdp().token())

    assert result == Rejected(Rejection.KEYS_UNAVAILABLE)


async def test_a_page_that_is_not_a_key_set_is_keys_unavailable() -> None:
    idp = MockIdp()
    with idp.serve() as url:
        async with httpx.AsyncClient() as client:
            source = UrlKeys(f"{url}/garbage.json", client)
            result = await JwtVerifier(
                source, issuers=[ISSUER], audiences=[AUDIENCE]
            ).verify(idp.token())

    assert result == Rejected(Rejection.KEYS_UNAVAILABLE)


async def test_the_keys_that_were_fetched_before_still_work_when_a_later_fetch_fails() -> (
    None
):
    idp = MockIdp()
    clock = [1000.0]
    with idp.serve() as url:
        async with httpx.AsyncClient() as client:
            checker = url_verifier(url, client, max_age=100, clock=lambda: clock[0])
            assert isinstance(await checker.verify(idp.token()), Identity)
            idp.fail = True
            clock[0] += 200
            result = await checker.verify(idp.token())

    assert isinstance(result, Identity), "a failed refresh must not log everybody out"


async def test_the_url_source_refuses_to_follow_a_redirect() -> None:
    from starlette.applications import Starlette
    from starlette.responses import JSONResponse, RedirectResponse
    from starlette.routing import Route

    idp = MockIdp()

    async def real(request: object) -> JSONResponse:
        return JSONResponse(idp.jwks())

    async def moved(request: object) -> RedirectResponse:
        return RedirectResponse("/real.json")

    # The place that it sends the gate to has good keys: following would be accepted.
    app = Starlette(routes=[Route("/jwks.json", moved), Route("/real.json", real)])
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1"
    ) as client:
        source = UrlKeys("http://127.0.0.1/jwks.json", client)
        result = await JwtVerifier(
            source, issuers=[ISSUER], audiences=[AUDIENCE]
        ).verify(idp.token())

    assert result == Rejected(Rejection.KEYS_UNAVAILABLE)


def test_a_url_source_that_is_not_https_is_refused_at_the_start_unless_it_is_the_loopback() -> (
    None
):
    client = httpx.AsyncClient()
    with pytest.raises(ValueError, match="https"):
        UrlKeys("http://idp.example.com/jwks.json", client)
    UrlKeys("https://idp.example.com/jwks.json", client)
    UrlKeys("http://127.0.0.1:9000/jwks.json", client)


def test_key_errors_are_their_own_type() -> None:
    assert issubclass(KeysUnavailable, Exception)


def test_a_key_set_with_only_a_symmetric_key_is_refused_at_the_start() -> None:
    oct_key = {"kty": "oct", "kid": "shared", "k": "c2VjcmV0", "alg": "HS256"}

    with pytest.raises(ValueError, match="usable"):
        StaticKeys.from_jwks({"keys": [oct_key]})


def test_a_symmetric_key_next_to_a_public_key_is_left_out(idp: MockIdp) -> None:
    oct_key = {"kty": "oct", "kid": "shared", "k": "c2VjcmV0", "alg": "HS256"}

    keys = StaticKeys.from_jwks({"keys": [oct_key, idp.public_jwk("ec")]})

    import asyncio

    assert asyncio.run(keys.key_for("shared")) is None
    assert asyncio.run(keys.key_for("ec-1")) is not None


def test_a_key_that_is_for_encryption_is_not_used_to_check_a_signature(
    idp: MockIdp,
) -> None:
    enc = idp.public_jwk("ec") | {"use": "enc"}

    with pytest.raises(ValueError, match="usable"):
        StaticKeys.from_jwks({"keys": [enc]})


@pytest.mark.parametrize(
    "data", [None, [], "keys", {"keys": "x"}, {"keys": []}, {"nokeys": []}]
)
def test_a_key_set_that_is_not_one_is_refused_at_the_start(data: object) -> None:
    with pytest.raises(ValueError, match="key"):
        StaticKeys.from_jwks(data)
