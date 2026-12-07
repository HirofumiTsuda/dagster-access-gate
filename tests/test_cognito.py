"""The gate with the tokens that Amazon Cognito gives, made by moto (a mock of the Cognito API).

The gate calls no API of Cognito: it sees a token and the keys that sign it. So what matters here is the shape of
the tokens, and moto gives that shape: the ID token has `aud` and `cognito:groups`; the access token has `client_id`
and no `aud`. AWS Emulator was tried by hand in the spike of #53 and is run from time to time; this is the usual test.

moto does not put `email` in the ID token (AWS Emulator does), so the test of the email signs its own token.
"""

import json
from dataclasses import dataclass
from pathlib import Path

import boto3  # type: ignore[import-untyped]
import httpx
import pytest
import requests
from fake_upstream import unused_url
from mock_idp import ISSUER as OWN_ISSUER
from mock_idp import MockIdp, claims
from moto import mock_aws
from starlette.datastructures import Headers

from dagster_access_gate.audit import AuditLog
from dagster_access_gate.authn import build_authenticator
from dagster_access_gate.identity import Identity, Rejected, Rejection
from dagster_access_gate.mutations import Role
from dagster_access_gate.proxy import create_app
from dagster_access_gate.settings import Settings

PREFIX = "DAGSTER_ACCESS_GATE_"
REGION = "us-east-1"
PASSWORD = "Passw0rd!x"
LAUNCH = json.dumps(
    {"query": "mutation { launchRun(executionParams: {}) { __typename } }"}
)


@dataclass(frozen=True)
class Pool:
    issuer: str
    client_id: str
    id_token: str
    access_token: str
    jwks: dict[str, object]


def make_pool(name: str, *, group: str | None) -> Pool:
    cognito = boto3.client("cognito-idp", REGION)
    pool_id = cognito.create_user_pool(PoolName=name)["UserPool"]["Id"]
    cognito.admin_create_user(
        UserPoolId=pool_id, Username=name, MessageAction="SUPPRESS"
    )
    cognito.admin_set_user_password(
        UserPoolId=pool_id, Username=name, Password=PASSWORD, Permanent=True
    )
    if group:
        cognito.create_group(UserPoolId=pool_id, GroupName=group)
        cognito.admin_add_user_to_group(
            UserPoolId=pool_id, Username=name, GroupName=group
        )
    client_id = cognito.create_user_pool_client(
        UserPoolId=pool_id, ClientName=name, ExplicitAuthFlows=["ADMIN_NO_SRP_AUTH"]
    )["UserPoolClient"]["ClientId"]
    result = cognito.admin_initiate_auth(
        UserPoolId=pool_id,
        ClientId=client_id,
        AuthFlow="ADMIN_NO_SRP_AUTH",
        AuthParameters={"USERNAME": name, "PASSWORD": PASSWORD},
    )["AuthenticationResult"]
    issuer = f"https://cognito-idp.{REGION}.amazonaws.com/{pool_id}"
    # moto answers this address while it is active, as AWS does.
    jwks = requests.get(issuer + "/.well-known/jwks.json", timeout=5).json()
    return Pool(issuer, client_id, result["IdToken"], result["AccessToken"], jwks)


@pytest.fixture(scope="module")
def pools() -> dict[str, Pool]:
    with mock_aws():
        return {
            "launcher": make_pool("alice", group="launchers"),
            "nobody": make_pool("bob", group=None),
        }


def settings(tmp_path: Path, pool: Pool, **changes: str) -> Settings:
    """What a reader of the README would set for Cognito: the keys as a file, the issuer, the app client."""
    keys = tmp_path / "jwks.json"
    keys.write_text(json.dumps(pool.jwks))
    environ = {
        PREFIX + "UPSTREAM": "http://127.0.0.1:3000",
        PREFIX + "JWT_KEY_FILE": str(keys),
        PREFIX + "JWT_ISSUERS": pool.issuer,
        PREFIX + "JWT_AUDIENCES": pool.client_id,
        PREFIX + "JWT_ALGORITHMS": "RS256",
        PREFIX + "JWT_GROUPS_CLAIM": "cognito:groups",
        PREFIX + "ROLES_GROUPS": "launchers=LAUNCHER",
    }
    return Settings.from_environ(environ | changes)


async def identify(settings: Settings, token: str) -> Identity | Rejected:
    authenticator = build_authenticator(settings.identity, httpx.AsyncClient())
    return await authenticator.identify(Headers({"authorization": "Bearer " + token}))


async def test_the_id_token_of_a_user_in_a_group_is_accepted_with_the_group(
    tmp_path: Path, pools: dict[str, Pool]
) -> None:
    pool = pools["launcher"]

    who = await identify(settings(tmp_path, pool), pool.id_token)

    assert isinstance(who, Identity)
    assert who.groups == ("launchers",)
    assert who.subject, "the sub of the token is the name in the lines"


async def test_the_group_of_the_token_gives_the_role_of_the_map(
    tmp_path: Path, pools: dict[str, Pool]
) -> None:
    pool = pools["launcher"]
    config = settings(tmp_path, pool)

    who = await identify(config, pool.id_token)

    assert isinstance(who, Identity)
    assert config.roles.role_of(who) is Role.LAUNCHER


async def test_the_access_token_is_refused_because_it_has_no_aud(
    tmp_path: Path, pools: dict[str, Pool]
) -> None:
    # Cognito's access token names the app in `client_id`. The gate asks for `aud`, so it is the ID token to use.
    pool = pools["launcher"]

    who = await identify(settings(tmp_path, pool), pool.access_token)

    assert who == Rejected(Rejection.MISSING_CLAIM)


async def test_a_user_in_no_group_is_identified_and_has_no_role(
    tmp_path: Path, pools: dict[str, Pool]
) -> None:
    pool = pools["nobody"]
    config = settings(tmp_path, pool)

    who = await identify(config, pool.id_token)

    assert isinstance(who, Identity)
    assert who.groups == ()
    assert config.roles.role_of(who) is None


async def test_the_token_of_another_app_client_is_refused(
    tmp_path: Path, pools: dict[str, Pool]
) -> None:
    pool = pools["launcher"]
    other = pools["nobody"].client_id

    who = await identify(
        settings(tmp_path, pool, **{PREFIX + "JWT_AUDIENCES": other}), pool.id_token
    )

    assert who == Rejected(Rejection.WRONG_AUDIENCE)


async def test_a_token_of_another_user_pool_is_refused_though_the_key_is_the_same(
    tmp_path: Path, pools: dict[str, Pool]
) -> None:
    # moto signs every pool with the same key, so the signature passes and only the issuer can tell the pools apart.
    mine, other = pools["launcher"], pools["nobody"]

    who = await identify(
        settings(
            tmp_path,
            mine,
            **{PREFIX + "JWT_AUDIENCES": other.client_id},
        ),
        other.id_token,
    )

    assert who == Rejected(Rejection.WRONG_ISSUER)


async def test_the_email_is_read_from_the_email_claim_of_a_token_that_has_one(
    tmp_path: Path,
) -> None:
    # moto's ID token has no `email` (AWS Emulator's has), so this token is signed here.
    idp = MockIdp()
    keys = tmp_path / "idp.pem"
    keys.write_bytes(idp.public_pem("ec"))
    config = Settings.from_environ(
        {
            PREFIX + "UPSTREAM": "http://127.0.0.1:3000",
            PREFIX + "JWT_KEY_FILE": str(keys),
            PREFIX + "JWT_ISSUERS": OWN_ISSUER,
            PREFIX + "JWT_AUDIENCES": "dagster-access-gate",
            PREFIX + "JWT_GROUPS_CLAIM": "cognito:groups",
        }
    )
    token = idp.token(
        claims(email="alice@example.com", **{"cognito:groups": ["launchers"]})
    )

    who = await identify(config, token)

    assert who == Identity("user-1", "alice@example.com", ("launchers",))


class NoAudit(AuditLog):
    def emit(self, event: object) -> None:
        pass


async def status_of(app: object, token: str) -> int:
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=transport, base_url="http://gate") as c:
        response = await c.post(
            "/graphql",
            content=LAUNCH,
            headers={
                "Content-Type": "application/json",
                "Authorization": "Bearer " + token,
            },
        )
    return response.status_code


async def test_through_the_gate_a_launcher_launches_and_the_others_do_not(
    tmp_path: Path, pools: dict[str, Pool]
) -> None:
    mine, other = pools["launcher"], pools["nobody"]
    config = settings(tmp_path, mine, **{PREFIX + "MODE": "enforce"})
    app = create_app(
        unused_url(),
        audit=NoAudit(),  # type: ignore[abstract]
        authenticator=build_authenticator(config.identity, httpx.AsyncClient()),
        policy=config.policy,
    )

    # 502: the gate let it through and tried the webserver, which is not there.
    assert await status_of(app, mine.id_token) == 502
    # a token of another pool is refused as not from the issuer, before any role
    assert await status_of(app, other.id_token) == 401
    # the access token has no `aud`
    assert await status_of(app, mine.access_token) == 401
