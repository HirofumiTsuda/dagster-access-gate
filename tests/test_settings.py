import pytest

from dagster_access_gate.jwt_settings import JwtSettings
from dagster_access_gate.mutations import Role
from dagster_access_gate.settings import Settings
from dagster_access_gate.settings_error import SettingsError

UPSTREAM = "DAGSTER_ACCESS_GATE_UPSTREAM"
PREFIX = "DAGSTER_ACCESS_GATE_JWT_"
# The least that the gate needs to start: where the keys are, who issues and who it is for.
JWT = {
    PREFIX + "KEY_FILE": "/etc/gate/idp.pem",
    PREFIX + "ISSUERS": "https://idp.example.com",
    PREFIX + "AUDIENCES": "dagster-access-gate",
}


def test_the_upstream_is_read_from_the_environment() -> None:
    settings = Settings.from_environ({**JWT, UPSTREAM: "http://127.0.0.1:3000"})

    assert settings.upstream == "http://127.0.0.1:3000"


def test_the_gate_refuses_to_start_without_an_upstream() -> None:
    with pytest.raises(SettingsError, match=UPSTREAM):
        Settings.from_environ(dict(JWT))


@pytest.mark.parametrize(
    "value", ["", "127.0.0.1:3000", "ftp://x", "http://", "http://x/with/a/path"]
)
def test_the_gate_refuses_an_upstream_that_is_not_a_plain_http_origin(
    value: str,
) -> None:
    with pytest.raises(SettingsError, match=UPSTREAM):
        Settings.from_environ({**JWT, UPSTREAM: value})


def test_the_listen_address_has_defaults_and_can_be_set() -> None:
    default = Settings.from_environ({**JWT, UPSTREAM: "http://x"})
    custom = Settings.from_environ(
        {**JWT, UPSTREAM: "http://x", "DAGSTER_ACCESS_GATE_PORT": "9000"}
    )

    assert (default.port, custom.port) == (8080, 9000)


def test_a_port_that_is_not_a_number_is_refused() -> None:
    with pytest.raises(SettingsError, match="DAGSTER_ACCESS_GATE_PORT"):
        Settings.from_environ(
            {**JWT, UPSTREAM: "http://x", "DAGSTER_ACCESS_GATE_PORT": "eighty"}
        )


RECORD = "DAGSTER_ACCESS_GATE_RECORD_RUN_CONFIG"
MAX_CONFIG = "DAGSTER_ACCESS_GATE_MAX_RUN_CONFIG"


def test_the_run_config_is_recorded_by_default() -> None:
    assert (
        Settings.from_environ({**JWT, UPSTREAM: "http://x"}).record_run_config is True
    )


@pytest.mark.parametrize("value", ["false", "False", "0", "no", "off", "FALSE"])
def test_the_run_config_can_be_turned_off(value: str) -> None:
    assert (
        Settings.from_environ(
            {**JWT, UPSTREAM: "http://x", RECORD: value}
        ).record_run_config
        is False
    )


@pytest.mark.parametrize("value", ["true", "True", "1", "yes", "on"])
def test_the_run_config_can_be_turned_on_explicitly(value: str) -> None:
    assert (
        Settings.from_environ(
            {**JWT, UPSTREAM: "http://x", RECORD: value}
        ).record_run_config
        is True
    )


@pytest.mark.parametrize("value", ["", "maybe", "2", "nope"])
def test_a_value_that_is_not_a_yes_or_a_no_is_refused(value: str) -> None:
    with pytest.raises(SettingsError, match=RECORD):
        Settings.from_environ({**JWT, UPSTREAM: "http://x", RECORD: value})


def test_the_limit_of_the_run_config_defaults_to_8_kb_and_can_be_set() -> None:
    assert Settings.from_environ({**JWT, UPSTREAM: "http://x"}).max_run_config == 8192
    assert (
        Settings.from_environ(
            {**JWT, UPSTREAM: "http://x", MAX_CONFIG: "2000"}
        ).max_run_config
        == 2000
    )


@pytest.mark.parametrize("value", ["", "big", "0", "-5", "1.5"])
def test_a_limit_that_is_not_a_positive_number_is_refused(value: str) -> None:
    with pytest.raises(SettingsError, match=MAX_CONFIG):
        Settings.from_environ({**JWT, UPSTREAM: "http://x", MAX_CONFIG: value})


MAX_RESPONSE = "DAGSTER_ACCESS_GATE_MAX_RESPONSE"


def test_the_limit_of_the_response_defaults_to_1_mb_and_can_be_set() -> None:
    assert (
        Settings.from_environ({**JWT, UPSTREAM: "http://x"}).max_response == 1_048_576
    )
    assert (
        Settings.from_environ(
            {**JWT, UPSTREAM: "http://x", MAX_RESPONSE: "5000"}
        ).max_response
        == 5000
    )


@pytest.mark.parametrize("value", ["", "big", "0", "-1", "2.5"])
def test_a_limit_of_the_response_that_is_not_a_positive_number_is_refused(
    value: str,
) -> None:
    with pytest.raises(SettingsError, match=MAX_RESPONSE):
        Settings.from_environ({**JWT, UPSTREAM: "http://x", MAX_RESPONSE: value})


def jwt_settings(environ: dict[str, str]) -> JwtSettings:
    identity = Settings.from_environ(environ).identity
    assert isinstance(identity, JwtSettings)
    return identity


def jwt_of(**changes: str | None) -> dict[str, str]:
    env = {k: v for k, v in JWT.items()}
    for name, value in changes.items():
        key = PREFIX + name
        if value is None:
            env.pop(key, None)
        else:
            env[key] = value
    return {UPSTREAM: "http://x", **env}


def test_the_identity_settings_have_defaults_for_everything_but_where_the_keys_are() -> (
    None
):
    jwt = jwt_settings(jwt_of())

    assert jwt.header == "Authorization"
    assert jwt.algorithms == ("ES256", "RS256")
    assert jwt.leeway == 30
    assert (jwt.subject_claim, jwt.email_claim, jwt.groups_claim) == (
        "sub",
        "email",
        None,
    )
    assert (jwt.key_file, jwt.jwks_url) == ("/etc/gate/idp.pem", None)
    assert (jwt.issuers, jwt.audiences) == (
        ("https://idp.example.com",),
        ("dagster-access-gate",),
    )


def test_every_identity_setting_can_be_set() -> None:
    env = jwt_of(
        KEY_FILE=None,
        JWKS_URL="https://idp.example.com/keys",
        HEADER="X-Goog-IAP-JWT-Assertion",
        ISSUERS="https://a.example.com, https://b.example.com/v2.0",
        AUDIENCES="one,two",
        ALGORITHMS="ES256",
        LEEWAY="5",
        SUBJECT_CLAIM="oid",
        EMAIL_CLAIM="preferred_username",
        GROUPS_CLAIM="roles",
    )

    jwt = jwt_settings(env)

    assert jwt.jwks_url == "https://idp.example.com/keys" and jwt.key_file is None
    assert jwt.header == "X-Goog-IAP-JWT-Assertion"
    assert jwt.issuers == ("https://a.example.com", "https://b.example.com/v2.0")
    assert jwt.audiences == ("one", "two")
    assert (jwt.algorithms, jwt.leeway) == (("ES256",), 5)
    assert (jwt.subject_claim, jwt.email_claim, jwt.groups_claim) == (
        "oid",
        "preferred_username",
        "roles",
    )


def test_the_gate_refuses_to_start_without_a_place_for_the_keys() -> None:
    with pytest.raises(SettingsError, match="JWKS_URL.*KEY_FILE|KEY_FILE.*JWKS_URL"):
        Settings.from_environ(jwt_of(KEY_FILE=None))


def test_the_gate_refuses_to_start_with_two_places_for_the_keys() -> None:
    with pytest.raises(SettingsError, match="only one"):
        Settings.from_environ(jwt_of(JWKS_URL="https://idp.example.com/keys"))


@pytest.mark.parametrize("name", ["ISSUERS", "AUDIENCES"])
@pytest.mark.parametrize("value", [None, "", " ", ",", " , "])
def test_the_gate_refuses_to_start_without_an_issuer_or_an_audience(
    name: str, value: str | None
) -> None:
    with pytest.raises(SettingsError, match=name):
        Settings.from_environ(jwt_of(**{name: value}))


@pytest.mark.parametrize("value", ["none", "HS256", "ES256,HS512", "NONE", "", "rs256"])
def test_the_gate_refuses_to_start_with_an_algorithm_that_is_none_or_hmac_or_unknown(
    value: str,
) -> None:
    with pytest.raises(SettingsError, match="ALGORITHMS"):
        Settings.from_environ(jwt_of(ALGORITHMS=value))


@pytest.mark.parametrize("value", ["", "soon", "-1", "nan", "inf"])
def test_the_gate_refuses_to_start_with_a_leeway_that_is_not_a_number_of_seconds_from_zero_up(
    value: str,
) -> None:
    with pytest.raises(SettingsError, match="LEEWAY"):
        Settings.from_environ(jwt_of(LEEWAY=value))


@pytest.mark.parametrize(
    "value",
    ["http://idp.example.com/keys", "ftp://x/keys", "idp.example.com/keys", "https://"],
)
def test_the_gate_refuses_a_keys_url_that_is_not_https_unless_it_is_the_loopback(
    value: str,
) -> None:
    with pytest.raises(SettingsError, match="JWKS_URL"):
        Settings.from_environ(jwt_of(KEY_FILE=None, JWKS_URL=value))


def test_a_keys_url_on_the_loopback_may_be_plain_http() -> None:
    jwt = jwt_settings(jwt_of(KEY_FILE=None, JWKS_URL="http://127.0.0.1:9000/keys"))

    assert jwt.jwks_url == "http://127.0.0.1:9000/keys"


@pytest.mark.parametrize("value", ["", " ", "Bad Header", "bad:header", "x\ny"])
def test_the_gate_refuses_a_name_of_header_that_is_not_one(value: str) -> None:
    with pytest.raises(SettingsError, match="HEADER"):
        Settings.from_environ(jwt_of(HEADER=value))


@pytest.mark.parametrize("name", ["SUBJECT_CLAIM", "EMAIL_CLAIM"])
def test_the_gate_refuses_an_empty_name_of_claim(name: str) -> None:
    with pytest.raises(SettingsError, match=name):
        Settings.from_environ(jwt_of(**{name: ""}))


def test_with_no_identity_setting_at_all_the_message_says_what_is_missing() -> None:
    with pytest.raises(SettingsError, match="identity"):
        Settings.from_environ({UPSTREAM: "http://x"})


MODE = "DAGSTER_ACCESS_GATE_MODE"
ROLES_GROUPS = "DAGSTER_ACCESS_GATE_ROLES_GROUPS"
ROLES_USERS = "DAGSTER_ACCESS_GATE_ROLES_USERS"
DEFAULT_ROLE = "DAGSTER_ACCESS_GATE_DEFAULT_ROLE"


def enforcing(**changes: str | None) -> dict[str, str]:
    env = {
        **jwt_of(GROUPS_CLAIM="groups"),
        MODE: "enforce",
        ROLES_GROUPS: "admins=ADMIN",
    }
    for name, value in changes.items():
        key = {
            "mode": MODE,
            "groups": ROLES_GROUPS,
            "users": ROLES_USERS,
            "default": DEFAULT_ROLE,
            "claim": PREFIX + "GROUPS_CLAIM",
        }[name]
        if value is None:
            env.pop(key, None)
        else:
            env[key] = value
    return env


def test_the_mode_is_audit_only_by_default_and_nobody_has_a_role() -> None:
    settings = Settings.from_environ(jwt_of())

    assert settings.mode.value == "audit-only"
    assert settings.roles.can_give_a_role() is False


@pytest.mark.parametrize("value", ["enforce", "ENFORCE", " enforce "])
def test_the_mode_can_be_enforce(value: str) -> None:
    assert Settings.from_environ(enforcing(mode=value)).mode.value == "enforce"


@pytest.mark.parametrize("value", ["", "audit", "enforcing", "on", "off"])
def test_a_mode_that_is_neither_is_refused(value: str) -> None:
    with pytest.raises(SettingsError, match=MODE):
        Settings.from_environ(enforcing(mode=value))


def test_the_roles_of_groups_and_users_are_read() -> None:
    env = enforcing(
        groups="admins=ADMIN, data-eng=editor ,analysts=VIEWER",
        users="alice@example.com=LAUNCHER,u-123=admin",
        default="viewer",
    )

    roles = Settings.from_environ(env).roles

    assert roles.groups == {
        "admins": Role.ADMIN,
        "data-eng": Role.EDITOR,
        "analysts": Role.VIEWER,
    }
    assert roles.users == {"alice@example.com": Role.LAUNCHER, "u-123": Role.ADMIN}
    assert roles.default is Role.VIEWER


def test_a_group_name_may_hold_an_equals_sign_because_the_role_is_after_the_last_one() -> (
    None
):
    roles = Settings.from_environ(enforcing(groups="cn=admins=ADMIN")).roles

    assert roles.groups == {"cn=admins": Role.ADMIN}


def test_a_group_name_cannot_hold_a_comma_because_a_comma_ends_the_entry() -> None:
    with pytest.raises(SettingsError, match=ROLES_GROUPS):
        Settings.from_environ(enforcing(groups="cn=admins,ou=x=ADMIN"))


@pytest.mark.parametrize("name", ["groups", "users"])
@pytest.mark.parametrize(
    "value",
    [
        "admins",
        "admins=",
        "=ADMIN",
        "admins=BOSS",
        "admins=ADMIN,ops",
        "a=ADMIN,a=VIEWER",
    ],
)
def test_a_role_entry_that_is_not_name_equals_role_is_refused(
    name: str, value: str
) -> None:
    variable = ROLES_GROUPS if name == "groups" else ROLES_USERS
    env = enforcing(**{name: value}) | {ROLES_USERS: "u=ADMIN"}
    env[variable] = value

    with pytest.raises(SettingsError, match=variable):
        Settings.from_environ(env)


@pytest.mark.parametrize("value", ["BOSS", "none", "0", "ADMIN,VIEWER"])
def test_a_default_role_that_is_not_one_of_the_four_is_refused(value: str) -> None:
    with pytest.raises(SettingsError, match=DEFAULT_ROLE):
        Settings.from_environ(enforcing(default=value))


def test_an_empty_default_role_means_none() -> None:
    assert Settings.from_environ(enforcing(default="")).roles.default is None


def test_enforce_refuses_to_start_when_nobody_can_get_a_role() -> None:
    env = enforcing(groups=None)

    with pytest.raises(SettingsError, match="nobody"):
        Settings.from_environ(env)


def test_enforce_refuses_to_start_with_a_group_map_and_no_claim_that_holds_the_groups() -> (
    None
):
    with pytest.raises(SettingsError, match="GROUPS_CLAIM"):
        Settings.from_environ(enforcing(claim=None))


def test_enforce_starts_with_only_users_or_only_a_default_and_no_groups_claim() -> None:
    by_user = enforcing(groups=None, users="u-1=ADMIN", claim=None)
    by_default = enforcing(groups=None, default="VIEWER", claim=None)

    assert Settings.from_environ(by_user).roles.users == {"u-1": Role.ADMIN}
    assert Settings.from_environ(by_default).roles.default is Role.VIEWER


def test_audit_only_accepts_roles_that_are_set_but_does_not_need_any() -> None:
    env = jwt_of(GROUPS_CLAIM="groups") | {ROLES_GROUPS: "admins=ADMIN"}

    assert Settings.from_environ(env).roles.groups == {"admins": Role.ADMIN}
    assert Settings.from_environ(jwt_of()).mode.value == "audit-only"


def test_audit_only_still_refuses_a_role_entry_that_is_wrong() -> None:
    with pytest.raises(SettingsError, match=ROLES_GROUPS):
        Settings.from_environ(jwt_of() | {ROLES_GROUPS: "admins=BOSS"})


def test_a_port_that_is_the_variable_of_a_kubernetes_service_says_where_it_comes_from() -> (
    None
):
    # Kubernetes puts, in each pod, a variable for each Service of the namespace, named after the Service and written
    # like a link of Docker. A Service called dagster-access-gate makes DAGSTER_ACCESS_GATE_PORT=tcp://10.96.0.1:80,
    # which is the name of the port setting of the gate. The gate has to refuse it (a URL is not a port), and its
    # message has to say where the value comes from: "must be a number" alone sends a person to look for a typo.
    with pytest.raises(SettingsError) as error:
        Settings.from_environ(
            {
                **JWT,
                UPSTREAM: "http://x",
                "DAGSTER_ACCESS_GATE_PORT": "tcp://10.96.127.110:80",
            }
        )

    message = str(error.value)
    assert "DAGSTER_ACCESS_GATE_PORT" in message
    assert "tcp://10.96.127.110:80" in message
    assert "Kubernetes" in message and "enableServiceLinks" in message


def test_a_port_that_is_just_wrong_does_not_blame_kubernetes() -> None:
    with pytest.raises(SettingsError) as error:
        Settings.from_environ(
            {**JWT, UPSTREAM: "http://x", "DAGSTER_ACCESS_GATE_PORT": "eighty"}
        )

    assert "Kubernetes" not in str(error.value)


def test_the_limits_of_a_request_have_defaults_that_a_normal_use_does_not_reach() -> (
    None
):
    settings = Settings.from_environ(jwt_of())

    assert settings.max_request_body == 1_048_576
    assert settings.body_timeout == 30.0


def test_the_limits_of_a_request_are_settings() -> None:
    settings = Settings.from_environ(
        jwt_of()
        | {
            "DAGSTER_ACCESS_GATE_MAX_REQUEST_BODY": "2048",
            "DAGSTER_ACCESS_GATE_REQUEST_BODY_TIMEOUT": "2.5",
        }
    )

    assert (settings.max_request_body, settings.body_timeout) == (2048, 2.5)


@pytest.mark.parametrize("value", ["0", "-1", "abc", "", "1.5", "nan", "inf"])
def test_a_limit_of_the_body_that_is_not_a_positive_whole_number_is_refused(
    value: str,
) -> None:
    with pytest.raises(SettingsError, match="MAX_REQUEST_BODY"):
        Settings.from_environ(
            jwt_of() | {"DAGSTER_ACCESS_GATE_MAX_REQUEST_BODY": value}
        )


@pytest.mark.parametrize("value", ["0", "-1", "abc", "", "nan", "inf"])
def test_a_time_for_the_body_that_is_not_a_positive_number_of_seconds_is_refused(
    value: str,
) -> None:
    with pytest.raises(SettingsError, match="REQUEST_BODY_TIMEOUT"):
        Settings.from_environ(
            jwt_of() | {"DAGSTER_ACCESS_GATE_REQUEST_BODY_TIMEOUT": value}
        )


def test_a_mutation_that_needs_no_preflight_is_refused_unless_the_setting_says_so() -> (
    None
):
    assert Settings.from_environ(jwt_of()).allow_simple_mutations is False
    on = Settings.from_environ(
        jwt_of() | {"DAGSTER_ACCESS_GATE_ALLOW_SIMPLE_MUTATIONS": "true"}
    )
    assert on.allow_simple_mutations is True


@pytest.mark.parametrize("value", ["", "maybe", "2"])
def test_the_setting_for_simple_mutations_must_be_true_or_false(value: str) -> None:
    with pytest.raises(SettingsError, match="ALLOW_SIMPLE_MUTATIONS"):
        Settings.from_environ(
            jwt_of() | {"DAGSTER_ACCESS_GATE_ALLOW_SIMPLE_MUTATIONS": value}
        )
