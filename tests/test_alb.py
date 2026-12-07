"""The `alb` source: the identity that an ALB sends in `x-amzn-oidc-data`.

What the AWS documentation asks is checked here: the signature, and that the `signer` is the ARN of the load balancer, before
anything is taken from the payload. What it leaves open is checked as well: where `exp` is (the header or the payload), which is
**not verified against a real ALB**, so both are read and one of them is required.
"""

import json
from typing import Any

import httpx
import pytest
from alb_helpers import ARN, BASE, Alb, FakeClock, KeyEndpoint, b64, rsa_pem
from audit_helpers import KILL, ListAuditLog
from fake_upstream import serve
from starlette.datastructures import Headers

from dagster_access_gate.alb import (
    ALB_HEADER,
    LEGACY_HEADERS,
    AlbAuthenticator,
    AlbKeys,
    parse_alb_arn,
)
from dagster_access_gate.identity import Identity, Rejected, Rejection
from dagster_access_gate.mutations import Role
from dagster_access_gate.policy import Policy
from dagster_access_gate.proxy import create_app
from dagster_access_gate.record import Mode
from dagster_access_gate.roles import RoleMap

NOW = 1_000_000.0


def setup(
    clock: FakeClock | None = None, **keys: Any
) -> tuple[Alb, KeyEndpoint, AlbAuthenticator]:
    clock = clock or FakeClock(NOW)
    alb = Alb(clock=clock)
    endpoint = KeyEndpoint()
    endpoint.add(alb)
    auth = AlbAuthenticator(
        AlbKeys(BASE, endpoint.client(), clock=clock, **keys),
        ARN,
        groups_claim="groups",
        clock=clock,
    )
    return alb, endpoint, auth


def headers(token: str) -> Headers:
    return Headers({ALB_HEADER: token})


async def identify(auth: AlbAuthenticator, token: str) -> Identity | Rejected:
    return await auth.identify(headers(token))


# ---- a good token


async def test_a_token_in_the_form_of_the_documentation_is_accepted_padding_and_all() -> (
    None
):
    alb, _endpoint, auth = setup()
    token = alb.token()

    assert "=" in token, "the parts carry the padding that an ALB writes"
    assert await identify(auth, token) == Identity("user-1", "alice@example.com", ())


async def test_the_groups_are_read_from_the_claim_that_is_named() -> None:
    alb, _, auth = setup()

    who = await identify(auth, alb.token(alb.payload(groups=["launchers", "ops"])))

    assert who == Identity("user-1", "alice@example.com", ("launchers", "ops"))


async def test_the_key_is_asked_for_at_the_url_of_the_documentation() -> None:
    alb, endpoint, auth = setup()

    await identify(auth, alb.token())

    assert endpoint.urls == [f"{BASE}/{alb.kid}"]


# ---- where exp is


async def test_an_exp_in_the_payload_only_is_enough() -> None:
    alb, _, auth = setup()

    assert isinstance(
        await identify(auth, alb.token(header=alb.header(exp=None))), Identity
    )


async def test_an_exp_in_the_header_only_is_enough() -> None:
    alb, _, auth = setup()

    assert isinstance(await identify(auth, alb.token(alb.payload(exp=None))), Identity)


async def test_with_no_exp_anywhere_the_token_is_refused() -> None:
    alb, _, auth = setup()

    who = await identify(auth, alb.token(alb.payload(exp=None), alb.header(exp=None)))

    assert who == Rejected(Rejection.MISSING_CLAIM)


async def test_when_both_have_an_exp_the_earlier_counts() -> None:
    alb, _, auth = setup()
    past, future = int(NOW) - 3600, int(NOW) + 3600

    in_header = await identify(
        auth, alb.token(alb.payload(exp=future), alb.header(exp=past))
    )
    in_payload = await identify(
        auth, alb.token(alb.payload(exp=past), alb.header(exp=future))
    )

    assert (in_header, in_payload) == (
        Rejected(Rejection.EXPIRED),
        Rejected(Rejection.EXPIRED),
    )


async def test_an_expired_token_is_refused_beyond_the_leeway_and_not_within_it() -> (
    None
):
    alb, _, auth = setup()

    within = alb.token(alb.payload(exp=int(NOW) - 10), alb.header(exp=None))
    beyond = alb.token(alb.payload(exp=int(NOW) - 31), alb.header(exp=None))

    assert isinstance(await identify(auth, within), Identity)
    assert await identify(auth, beyond) == Rejected(Rejection.EXPIRED)


@pytest.mark.parametrize("exp", ["soon", "1000060", True, [1], None])
async def test_an_exp_that_is_not_a_number_is_refused(exp: object) -> None:
    alb, _, auth = setup()
    # None is a field that is there with no value, which is not the same as no field.
    payload = alb.payload() | {"exp": exp}

    who = await identify(auth, alb.token(payload, alb.header(exp=None)))

    assert isinstance(who, Rejected)


# ---- the signer, and what is checked before a key is fetched


async def test_a_token_of_another_load_balancer_is_refused_and_no_key_is_fetched() -> (
    None
):
    alb, endpoint, auth = setup()
    other = ARN.replace("dagster", "another")

    who = await identify(auth, alb.token(header=alb.header(signer=other)))

    assert who == Rejected(Rejection.WRONG_SIGNER)
    assert endpoint.requests == [], (
        "the endpoint of the keys must not be asked about a token that is not ours"
    )


@pytest.mark.parametrize(
    "signer", [None, "", ARN.upper(), ARN + " ", " " + ARN, ARN[:-1], 7, [ARN]]
)
async def test_the_signer_has_to_be_the_arn_exactly(signer: object) -> None:
    alb, endpoint, auth = setup()
    header = alb.header() | {"signer": signer}
    if signer is None:
        header.pop("signer")

    who = await identify(auth, alb.token(header=header))

    assert who == Rejected(Rejection.WRONG_SIGNER)
    assert endpoint.requests == []


@pytest.mark.parametrize(
    "alg", ["none", "HS256", "RS256", "ES384", "ES512", "es256", "", None]
)
async def test_only_es256_is_taken_and_no_key_is_fetched(alg: object) -> None:
    alb, endpoint, auth = setup()
    header = alb.header() | {"alg": alg}

    who = await identify(auth, alb.token(header=header))

    assert who == Rejected(Rejection.ALGORITHM_NOT_ALLOWED)
    assert endpoint.requests == []


async def test_a_token_signed_by_another_key_under_the_kid_is_refused() -> None:
    alb, _, auth = setup()
    other = Alb(clock=alb.clock)

    who = await identify(auth, alb.token(key=other.key))

    assert who == Rejected(Rejection.BAD_SIGNATURE)


async def test_a_payload_that_was_changed_after_it_was_signed_is_refused() -> None:
    alb, _, auth = setup()
    head, _, tail = alb.token().split(".", 2)
    forged = b64(json.dumps(alb.payload(sub="somebody-else")).encode())

    who = await identify(auth, f"{head}.{forged}.{tail}")

    assert who == Rejected(Rejection.BAD_SIGNATURE)


# ---- the kid builds a URL, so it is checked first

HOSTILE_KIDS = [
    "../../etc/passwd",
    "..",
    "../" + "a" * 8 + "-aaaa-aaaa-aaaa-" + "a" * 12,
    "@evil.example.com",
    "evil.example.com/#",
    "12345678-1234-1234-1234-123456789012/../x",
    "12345678-1234-1234-1234-123456789012?x=1",
    "12345678-1234-1234-1234-123456789012#",
    "12345678-1234-1234-1234-12345678901",
    "12345678-1234-1234-1234-1234567890123",
    "gggggggg-gggg-gggg-gggg-gggggggggggg",
    "abc",
    "",
    " ",
    "a" * 300,
    "12345678-1234-1234-1234-123456789012\n",
    "12345678-1234-1234-1234-123456789012%2f..",
    "１２３４５６７８-1234-1234-1234-123456789012",
]


@pytest.mark.parametrize("kid", HOSTILE_KIDS)
async def test_a_kid_that_is_not_the_shape_of_a_uuid_is_refused_and_never_makes_a_url(
    kid: str,
) -> None:
    alb, endpoint, auth = setup()

    who = await identify(auth, alb.token(header=alb.header(kid=kid)))

    assert who == Rejected(Rejection.MALFORMED)
    assert endpoint.requests == []


@pytest.mark.parametrize("kid", [None, 7, ["12345678-1234-1234-1234-123456789012"]])
async def test_a_missing_or_not_text_kid_is_refused(kid: object) -> None:
    alb, endpoint, auth = setup()
    header = alb.header() | {"kid": kid}
    if kid is None:
        header.pop("kid")

    who = await identify(auth, alb.token(header=header))

    assert who == Rejected(Rejection.MALFORMED)
    assert endpoint.requests == []


# ---- the endpoint of the keys


async def test_a_redirect_from_the_endpoint_is_not_followed() -> None:
    alb, endpoint, auth = setup()
    endpoint.redirect_to = "https://evil.example.com/key"

    who = await identify(auth, alb.token())

    assert who == Rejected(Rejection.KEYS_UNAVAILABLE)
    assert endpoint.urls == [f"{BASE}/{alb.kid}"], (
        "the place that it was sent to must never be asked"
    )


async def test_a_kid_that_the_endpoint_does_not_know_is_an_unknown_key() -> None:
    alb, endpoint, auth = setup()
    endpoint.keys.clear()

    assert await identify(auth, alb.token()) == Rejected(Rejection.UNKNOWN_KEY)


@pytest.mark.parametrize("status", [500, 502, 503, 429, 301, 204])
async def test_an_endpoint_that_does_not_answer_with_a_key_is_keys_unavailable(
    status: int,
) -> None:
    alb, endpoint, auth = setup()
    endpoint.status = status

    assert await identify(auth, alb.token()) == Rejected(Rejection.KEYS_UNAVAILABLE)


async def test_an_endpoint_that_is_down_is_keys_unavailable() -> None:
    alb, endpoint, auth = setup()
    endpoint.fail = True

    assert await identify(auth, alb.token()) == Rejected(Rejection.KEYS_UNAVAILABLE)


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"not a key",
        b"-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n",
        rsa_pem(),
        b"x" * 100_000,
    ],
    ids=["empty", "garbage", "broken pem", "an rsa key", "too large"],
)
async def test_a_key_that_is_not_a_p256_key_in_a_small_pem_is_not_used(
    body: bytes,
) -> None:
    alb, endpoint, auth = setup()
    endpoint.body = body

    assert await identify(auth, alb.token()) == Rejected(Rejection.KEYS_UNAVAILABLE)


# ---- the cache, and the limit on asking


async def test_a_key_is_fetched_once_for_many_tokens_and_again_after_a_while() -> None:
    clock = FakeClock(NOW)
    alb, endpoint, auth = setup(clock, max_age=3600)

    for _ in range(5):
        assert isinstance(await identify(auth, alb.token()), Identity)
    clock.now += 3601
    assert isinstance(await identify(auth, alb.token()), Identity)

    assert len(endpoint.requests) == 2


async def test_when_the_key_cannot_be_fetched_again_the_key_that_was_fetched_goes_on_working() -> (
    None
):
    clock = FakeClock(NOW)
    alb, endpoint, auth = setup(clock, max_age=3600)
    assert isinstance(await identify(auth, alb.token()), Identity)

    clock.now += 3601
    endpoint.fail = True

    assert isinstance(await identify(auth, alb.token()), Identity), (
        "a failed refresh must not log everybody out"
    )


async def test_a_kid_that_is_made_up_is_asked_for_once_in_a_while() -> None:
    clock = FakeClock(NOW)
    alb, endpoint, auth = setup(clock, unknown_ttl=30)
    endpoint.keys.clear()
    token = alb.token()

    for _ in range(5):
        assert await identify(auth, token) == Rejected(Rejection.UNKNOWN_KEY)
    assert len(endpoint.requests) == 1
    clock.now += 31
    await identify(auth, token)

    assert len(endpoint.requests) == 2


async def test_many_made_up_kids_cannot_make_the_gate_fetch_without_end() -> None:
    clock = FakeClock(NOW)
    _alb, endpoint, auth = setup(clock, max_fetches=5, window=60)
    endpoint.keys.clear()

    for _ in range(40):
        stranger = Alb(clock=clock)  # a signer that is right and a kid that nobody has
        stranger.arn = ARN
        await identify(auth, stranger.token())

    assert len(endpoint.requests) == 5
    clock.now += 61
    await identify(auth, Alb(clock=clock).token())
    assert len(endpoint.requests) == 6


# ---- the headers


async def test_no_header_is_no_token() -> None:
    _, _, auth = setup()

    assert await auth.identify(Headers({})) == Rejected(Rejection.NO_TOKEN)
    assert await auth.identify(headers("   ")) == Rejected(Rejection.NO_TOKEN)


async def test_two_headers_are_malformed_because_which_counts_is_not_to_be_guessed() -> (
    None
):
    alb, _, auth = setup()
    raw = [(ALB_HEADER.encode(), alb.token().encode()), (ALB_HEADER.encode(), b"other")]

    assert await auth.identify(Headers(raw=raw)) == Rejected(Rejection.MALFORMED)


async def test_the_name_of_the_header_is_found_whatever_its_case() -> None:
    alb, _, auth = setup()

    who = await auth.identify(Headers({"X-Amzn-Oidc-Data": alb.token()}))

    assert isinstance(who, Identity)


async def test_the_authorization_header_is_not_a_way_in_for_this_source() -> None:
    alb, endpoint, auth = setup()

    who = await auth.identify(Headers({"Authorization": f"Bearer {alb.token()}"}))

    assert who == Rejected(Rejection.NO_TOKEN)
    assert endpoint.requests == []


async def test_a_token_that_is_too_long_or_not_a_jwt_is_malformed() -> None:
    _alb, endpoint, auth = setup()

    assert await identify(auth, "a" * 40_000) == Rejected(Rejection.MALFORMED)
    assert await identify(auth, "not.a.jwt") == Rejected(Rejection.MALFORMED)
    assert await identify(auth, "x") == Rejected(Rejection.MALFORMED)
    assert endpoint.requests == []


@pytest.mark.parametrize("subject", [None, "", 7, ["a"]])
async def test_a_payload_without_a_subject_is_refused(subject: object) -> None:
    alb, _, auth = setup()
    payload = alb.payload() | {"sub": subject}
    if subject is None:
        payload.pop("sub")

    assert await identify(auth, alb.token(payload)) == Rejected(Rejection.NO_SUBJECT)


async def test_the_headers_that_carry_a_credential_are_the_signed_one_and_the_two_unsigned() -> (
    None
):
    _, _, auth = setup()

    assert auth.credential_headers == {
        "x-amzn-oidc-data",
        "x-amzn-oidc-accesstoken",
        "x-amzn-oidc-identity",
    }
    assert set(LEGACY_HEADERS) == {"x-amzn-oidc-accesstoken", "x-amzn-oidc-identity"}


async def test_the_unsigned_headers_are_never_what_says_who_it_is() -> None:
    _, endpoint, auth = setup()

    who = await auth.identify(
        Headers({"x-amzn-oidc-identity": "admin", "x-amzn-oidc-accesstoken": "token"})
    )

    assert who == Rejected(Rejection.NO_TOKEN)
    assert endpoint.requests == []


# ---- the ARN


def test_the_arn_of_an_application_load_balancer_gives_its_region() -> None:
    parsed = parse_alb_arn(ARN)

    assert (parsed.arn, parsed.region) == (ARN, "us-east-1")
    assert (
        parse_alb_arn(ARN.replace("us-east-1", "ap-northeast-1")).region
        == "ap-northeast-1"
    )


@pytest.mark.parametrize(
    "arn",
    [
        "",
        "dagster",
        ARN.replace("arn:aws:", "arn:aws-cn:"),
        ARN.replace("arn:aws:", "arn:aws-us-gov:"),
        ARN.replace("elasticloadbalancing", "s3"),
        ARN.replace("loadbalancer/app/", "loadbalancer/net/"),
        ARN.replace("loadbalancer/app/", "loadbalancer/"),
        ARN.replace("us-east-1", "nowhere"),
        ARN.replace("us-east-1", "us-east-1.evil.example.com"),
        ARN.replace("123456789012", "12345"),
        ARN + "/extra",
        ARN + "\n",
        " " + ARN,
        ARN.replace("50dc6c495c0c9188", "XYZ"),
        ARN.replace("dagster", "a" * 40),
        ARN.replace("dagster", "bad name"),
    ],
)
def test_a_string_that_is_not_the_arn_of_an_application_load_balancer_is_refused(
    arn: str,
) -> None:
    with pytest.raises(ValueError):
        parse_alb_arn(arn)


def test_the_keys_url_must_be_https_or_the_loopback() -> None:
    client = httpx.AsyncClient()

    with pytest.raises(ValueError, match="https"):
        AlbKeys("http://keys.example.com", client)
    AlbKeys("https://keys.example.com", client)
    AlbKeys("http://127.0.0.1:9", client)


# ---- through the gate


async def test_through_the_gate_the_user_is_named_the_role_comes_from_the_group_and_no_credential_reaches_the_webserver() -> (
    None
):
    clock = FakeClock(NOW)
    alb = Alb(clock=clock)
    endpoint = KeyEndpoint()
    endpoint.add(alb)
    auth = AlbAuthenticator(
        AlbKeys(BASE, endpoint.client(), clock=clock),
        ARN,
        groups_claim="groups",
        clock=clock,
    )
    audit = ListAuditLog()
    roles = RoleMap(groups={"launchers": Role.LAUNCHER})
    sent = {
        ALB_HEADER: alb.token(alb.payload(groups=["launchers"])),
        "x-amzn-oidc-accesstoken": "the-access-token-of-the-user",
        "x-amzn-oidc-identity": "user-1",
        "x-keep": "kept",
    }
    with serve() as upstream:
        app = create_app(
            upstream,
            audit=audit,
            authenticator=auth,
            policy=Policy(mode=Mode.ENFORCE, roles=roles),
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://gate"
        ) as client:
            echoed = await client.get("/echo/x", headers=sent)
            mutation = await client.post(
                "/graphql",
                content=json.dumps({"query": f"mutation {{ {KILL} }}"}),
                headers={**sent, "Content-Type": "application/json"},
            )

    seen = {name.lower() for name, _ in json.loads(echoed.text)["headers"]}
    assert echoed.status_code == 200
    assert not seen & {
        "x-amzn-oidc-data",
        "x-amzn-oidc-accesstoken",
        "x-amzn-oidc-identity",
    }
    assert "x-keep" in seen
    assert mutation.status_code == 200
    [line] = audit.events
    assert (line.sub, line.email, line.role, line.allowed) == (
        "user-1",
        "alice@example.com",
        "LAUNCHER",
        True,
    )


async def test_through_the_gate_a_token_of_another_load_balancer_is_a_401_with_no_name_and_no_key_fetch() -> (
    None
):
    clock = FakeClock(NOW)
    alb = Alb(arn=ARN.replace("dagster", "another"), clock=clock)
    endpoint = KeyEndpoint()
    endpoint.add(alb)
    auth = AlbAuthenticator(
        AlbKeys(BASE, endpoint.client(), clock=clock), ARN, clock=clock
    )
    audit = ListAuditLog()
    with serve() as upstream:
        app = create_app(upstream, audit=audit, authenticator=auth)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://gate"
        ) as client:
            response = await client.get("/echo/x", headers={ALB_HEADER: alb.token()})

    assert response.status_code == 401
    [line] = audit.events
    assert (line.event_type.value, line.reason, line.sub) == (
        "unauthenticated",
        "wrong_signer",
        None,
    )
    assert endpoint.requests == []
