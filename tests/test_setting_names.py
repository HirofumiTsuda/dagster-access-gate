"""The names of the environment variables are the interface of the gate (the README and every deployment
name them), so moving the code that reads them must not change one."""

from dagster_access_gate import alb_settings, jwt_settings, roles_settings, settings

PREFIX = "DAGSTER_ACCESS_GATE_"

NAMES = {
    "UPSTREAM",
    "HOST",
    "PORT",
    "RECORD_RUN_CONFIG",
    "MAX_RUN_CONFIG",
    "MAX_RESPONSE",
    "ALLOW_SIMPLE_MUTATIONS",
    "MAX_REQUEST_BODY",
    "REQUEST_BODY_TIMEOUT",
    "MODE",
    "ROLES_GROUPS",
    "ROLES_USERS",
    "DEFAULT_ROLE",
    "JWT_HEADER",
    "JWT_JWKS_URL",
    "JWT_KEY_FILE",
    "JWT_ISSUERS",
    "JWT_AUDIENCES",
    "JWT_ALGORITHMS",
    "JWT_LEEWAY",
    "JWT_SUBJECT_CLAIM",
    "JWT_EMAIL_CLAIM",
    "JWT_GROUPS_CLAIM",
    "IDENTITY",
    "ALB_ARN",
    "ALB_KEYS_URL",
}


def variables_in(*modules: object) -> dict[str, str]:
    found: dict[str, str] = {}
    for module in modules:
        for name, value in vars(module).items():
            if name.endswith("_VARIABLE") and isinstance(value, str):
                found[name] = value
    return found


def test_the_gate_reads_these_variables_and_no_others() -> None:
    found = variables_in(settings, jwt_settings, alb_settings, roles_settings)

    assert set(found.values()) == {PREFIX + n for n in NAMES}


def test_each_constant_is_named_after_its_variable() -> None:
    for constant, value in variables_in(
        settings, jwt_settings, alb_settings, roles_settings
    ).items():
        assert constant == value.removeprefix(PREFIX) + "_VARIABLE", constant
