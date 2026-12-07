from dataclasses import fields

from dagster_access_gate.mutations import Role
from dagster_access_gate.policy import Policy
from dagster_access_gate.record import Mode
from dagster_access_gate.roles import RoleMap
from dagster_access_gate.settings import Settings

PREFIX = "DAGSTER_ACCESS_GATE_"


def environ() -> dict[str, str]:
    """Every setting that the policy holds, set to something that is not its default."""
    return {
        PREFIX + "UPSTREAM": "http://127.0.0.1:3000",
        PREFIX + "JWT_KEY_FILE": __file__,
        PREFIX + "JWT_ISSUERS": "https://idp.example.com",
        PREFIX + "JWT_AUDIENCES": "dagster",
        PREFIX + "JWT_GROUPS_CLAIM": "groups",
        PREFIX + "MODE": "enforce",
        PREFIX + "ROLES_GROUPS": "admins=ADMIN",
        PREFIX + "DEFAULT_ROLE": "VIEWER",
        PREFIX + "RECORD_RUN_CONFIG": "false",
        PREFIX + "MAX_RESPONSE": "1234",
        PREFIX + "ALLOW_SIMPLE_MUTATIONS": "true",
        PREFIX + "MAX_REQUEST_BODY": "4321",
        PREFIX + "REQUEST_BODY_TIMEOUT": "7.5",
    }


def test_the_policy_of_the_settings_holds_every_field_of_a_policy() -> None:
    # A field that is added to Policy and not carried by Settings.policy would silently keep its default.
    settings = Settings.from_environ(environ())

    policy = settings.policy

    for field in fields(Policy):
        assert getattr(policy, field.name) == getattr(settings, field.name), field.name
    assert policy == Policy(
        mode=Mode.ENFORCE,
        roles=RoleMap(groups={"admins": Role.ADMIN}, default=Role.VIEWER),
        record_run_config=False,
        max_response=1234,
        allow_simple_mutations=True,
        max_request_body=4321,
        body_timeout=7.5,
    )


def test_every_setting_of_the_environment_above_differs_from_the_default() -> None:
    # Otherwise the test above would pass for a policy that ignored the settings.
    default = Policy()
    policy = Settings.from_environ(environ()).policy

    for field in fields(Policy):
        assert getattr(policy, field.name) != getattr(default, field.name), field.name
