"""The settings of the `alb` source, and the choice between it and `jwt`."""

import httpx
import pytest
from alb_helpers import ARN, BASE, Alb, KeyEndpoint
from starlette.datastructures import Headers

from dagster_access_gate.alb import AlbAuthenticator
from dagster_access_gate.alb_settings import AlbSettings
from dagster_access_gate.authn import JwtAuthenticator, build_authenticator
from dagster_access_gate.identity import Identity
from dagster_access_gate.jwt_settings import JwtSettings
from dagster_access_gate.settings import Settings
from dagster_access_gate.settings_error import SettingsError

PREFIX = "DAGSTER_ACCESS_GATE_"
UPSTREAM = PREFIX + "UPSTREAM"
IDENTITY = PREFIX + "IDENTITY"
ALB_ARN = PREFIX + "ALB_ARN"
ALB_KEYS_URL = PREFIX + "ALB_KEYS_URL"
JWT = {
    PREFIX + "JWT_JWKS_URL": "https://idp.example.com/jwks",
    PREFIX + "JWT_ISSUERS": "https://idp.example.com",
    PREFIX + "JWT_AUDIENCES": "dagster",
}


def alb_env(**extra: str) -> dict[str, str]:
    return {UPSTREAM: "http://x", IDENTITY: "alb", ALB_ARN: ARN} | extra


def test_the_identity_is_jwt_unless_it_is_said_to_be_alb() -> None:
    settings = Settings.from_environ({UPSTREAM: "http://x", **JWT})

    assert isinstance(settings.identity, JwtSettings)


def test_the_settings_of_an_alb_are_the_arn_its_region_and_the_keys_of_its_region() -> (
    None
):
    identity = Settings.from_environ(alb_env()).identity

    assert identity == AlbSettings(
        arn=ARN,
        region="us-east-1",
        keys_url="https://public-keys.auth.elb.us-east-1.amazonaws.com",
        leeway=30.0,
        subject_claim="sub",
        email_claim="email",
        groups_claim=None,
    )


@pytest.mark.parametrize("value", ["alb", "ALB", " alb "])
def test_the_name_of_the_source_is_not_case_sensitive(value: str) -> None:
    assert isinstance(
        Settings.from_environ(alb_env(**{IDENTITY: value})).identity, AlbSettings
    )


@pytest.mark.parametrize("value", ["", "saml", "alb,jwt", "none", "off"])
def test_a_source_that_is_not_jwt_or_alb_is_refused(value: str) -> None:
    with pytest.raises(SettingsError, match=IDENTITY):
        Settings.from_environ(alb_env(**{IDENTITY: value}))


def test_the_alb_source_needs_the_arn() -> None:
    env = alb_env()
    del env[ALB_ARN]

    with pytest.raises(SettingsError, match=ALB_ARN):
        Settings.from_environ(env)


@pytest.mark.parametrize(
    "arn",
    [
        "dagster",
        ARN.replace("arn:aws:", "arn:aws-cn:"),
        ARN.replace("arn:aws:", "arn:aws-us-gov:"),
        ARN.replace("loadbalancer/app/", "loadbalancer/net/"),
        ARN + " ",
        ARN.replace("us-east-1", "nowhere"),
    ],
)
def test_an_arn_that_is_not_that_of_an_application_load_balancer_in_the_aws_partition_is_refused(
    arn: str,
) -> None:
    with pytest.raises(SettingsError, match=ALB_ARN):
        Settings.from_environ(alb_env(**{ALB_ARN: arn}))


@pytest.mark.parametrize(
    "name", ["JWKS_URL", "KEY_FILE", "ISSUERS", "AUDIENCES", "ALGORITHMS", "HEADER"]
)
def test_what_belongs_to_the_jwt_source_is_refused_with_the_alb_source(
    name: str,
) -> None:
    # The two sources must not be mixed: a person who sets keys and issuers believes that they are in use.
    with pytest.raises(SettingsError, match=f"{PREFIX}JWT_{name}"):
        Settings.from_environ(alb_env(**{f"{PREFIX}JWT_{name}": "x"}))


@pytest.mark.parametrize("variable", [ALB_ARN, ALB_KEYS_URL])
def test_what_belongs_to_the_alb_source_is_refused_with_the_jwt_source(
    variable: str,
) -> None:
    with pytest.raises(SettingsError, match=variable):
        Settings.from_environ({UPSTREAM: "http://x", **JWT, variable: ARN})


def test_the_claims_and_the_leeway_are_those_of_the_jwt_settings() -> None:
    env = alb_env(
        **{
            PREFIX + "JWT_SUBJECT_CLAIM": "username",
            PREFIX + "JWT_EMAIL_CLAIM": "mail",
            PREFIX + "JWT_GROUPS_CLAIM": "groups",
            PREFIX + "JWT_LEEWAY": "5",
        }
    )

    identity = Settings.from_environ(env).identity

    assert isinstance(identity, AlbSettings)
    assert (
        identity.subject_claim,
        identity.email_claim,
        identity.groups_claim,
        identity.leeway,
    ) == (
        "username",
        "mail",
        "groups",
        5.0,
    )


@pytest.mark.parametrize(
    ("url", "ok"),
    [
        ("https://keys.example.com", True),
        ("https://keys.example.com/", True),
        ("http://127.0.0.1:9000", True),
        ("http://localhost:9000", True),
        ("http://keys.example.com", False),
        ("ftp://keys.example.com", False),
        ("keys.example.com", False),
        ("https://", False),
    ],
)
def test_the_url_of_the_keys_may_be_changed_for_a_test_but_must_be_https_or_the_loopback(
    url: str, ok: bool
) -> None:
    env = alb_env(**{ALB_KEYS_URL: url})

    if ok:
        assert Settings.from_environ(env).identity.keys_url == url.rstrip("/")  # type: ignore[union-attr]
    else:
        with pytest.raises(SettingsError, match=ALB_KEYS_URL):
            Settings.from_environ(env)


def test_in_enforce_groups_that_are_mapped_need_the_claim_that_holds_them_with_the_alb_source_too() -> (
    None
):
    env = alb_env(
        **{PREFIX + "MODE": "enforce", PREFIX + "ROLES_GROUPS": "admins=ADMIN"}
    )

    with pytest.raises(SettingsError, match="GROUPS_CLAIM"):
        Settings.from_environ(env)
    Settings.from_environ(env | {PREFIX + "JWT_GROUPS_CLAIM": "groups"})


async def test_the_authenticator_that_is_built_is_the_alb_one_and_it_verifies_a_token() -> (
    None
):
    alb = Alb()
    endpoint = KeyEndpoint()
    endpoint.add(alb)
    identity = Settings.from_environ(alb_env(**{ALB_KEYS_URL: BASE})).identity

    authenticator = build_authenticator(identity, endpoint.client())

    assert isinstance(authenticator, AlbAuthenticator)
    who = await authenticator.identify(Headers({"x-amzn-oidc-data": alb.token()}))
    assert who == Identity("user-1", "alice@example.com", ())


def test_the_jwt_source_still_builds_the_jwt_authenticator() -> None:
    identity = Settings.from_environ({UPSTREAM: "http://x", **JWT}).identity

    assert isinstance(identity, JwtSettings)
    assert isinstance(
        build_authenticator(identity, httpx.AsyncClient()), JwtAuthenticator
    )
