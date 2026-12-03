import pytest

from dagster_access_gate.settings import Settings, SettingsError

UPSTREAM = "DAGSTER_ACCESS_GATE_UPSTREAM"


def test_the_upstream_is_read_from_the_environment() -> None:
    settings = Settings.from_environ({UPSTREAM: "http://127.0.0.1:3000"})

    assert settings.upstream == "http://127.0.0.1:3000"


def test_the_gate_refuses_to_start_without_an_upstream() -> None:
    with pytest.raises(SettingsError, match=UPSTREAM):
        Settings.from_environ({})


@pytest.mark.parametrize(
    "value", ["", "127.0.0.1:3000", "ftp://x", "http://", "http://x/with/a/path"]
)
def test_the_gate_refuses_an_upstream_that_is_not_a_plain_http_origin(
    value: str,
) -> None:
    with pytest.raises(SettingsError, match=UPSTREAM):
        Settings.from_environ({UPSTREAM: value})


def test_the_listen_address_has_defaults_and_can_be_set() -> None:
    default = Settings.from_environ({UPSTREAM: "http://x"})
    custom = Settings.from_environ(
        {UPSTREAM: "http://x", "DAGSTER_ACCESS_GATE_PORT": "9000"}
    )

    assert (default.port, custom.port) == (8080, 9000)


def test_a_port_that_is_not_a_number_is_refused() -> None:
    with pytest.raises(SettingsError, match="DAGSTER_ACCESS_GATE_PORT"):
        Settings.from_environ(
            {UPSTREAM: "http://x", "DAGSTER_ACCESS_GATE_PORT": "eighty"}
        )


RECORD = "DAGSTER_ACCESS_GATE_RECORD_RUN_CONFIG"
MAX_CONFIG = "DAGSTER_ACCESS_GATE_MAX_RUN_CONFIG"


def test_the_run_config_is_recorded_by_default() -> None:
    assert Settings.from_environ({UPSTREAM: "http://x"}).record_run_config is True


@pytest.mark.parametrize("value", ["false", "False", "0", "no", "off", "FALSE"])
def test_the_run_config_can_be_turned_off(value: str) -> None:
    assert (
        Settings.from_environ({UPSTREAM: "http://x", RECORD: value}).record_run_config
        is False
    )


@pytest.mark.parametrize("value", ["true", "True", "1", "yes", "on"])
def test_the_run_config_can_be_turned_on_explicitly(value: str) -> None:
    assert (
        Settings.from_environ({UPSTREAM: "http://x", RECORD: value}).record_run_config
        is True
    )


@pytest.mark.parametrize("value", ["", "maybe", "2", "nope"])
def test_a_value_that_is_not_a_yes_or_a_no_is_refused(value: str) -> None:
    with pytest.raises(SettingsError, match=RECORD):
        Settings.from_environ({UPSTREAM: "http://x", RECORD: value})


def test_the_limit_of_the_run_config_defaults_to_8_kb_and_can_be_set() -> None:
    assert Settings.from_environ({UPSTREAM: "http://x"}).max_run_config == 8192
    assert (
        Settings.from_environ({UPSTREAM: "http://x", MAX_CONFIG: "2000"}).max_run_config
        == 2000
    )


@pytest.mark.parametrize("value", ["", "big", "0", "-5", "1.5"])
def test_a_limit_that_is_not_a_positive_number_is_refused(value: str) -> None:
    with pytest.raises(SettingsError, match=MAX_CONFIG):
        Settings.from_environ({UPSTREAM: "http://x", MAX_CONFIG: value})


MAX_RESPONSE = "DAGSTER_ACCESS_GATE_MAX_RESPONSE"


def test_the_limit_of_the_response_defaults_to_1_mb_and_can_be_set() -> None:
    assert Settings.from_environ({UPSTREAM: "http://x"}).max_response == 1_048_576
    assert (
        Settings.from_environ({UPSTREAM: "http://x", MAX_RESPONSE: "5000"}).max_response
        == 5000
    )


@pytest.mark.parametrize("value", ["", "big", "0", "-1", "2.5"])
def test_a_limit_of_the_response_that_is_not_a_positive_number_is_refused(
    value: str,
) -> None:
    with pytest.raises(SettingsError, match=MAX_RESPONSE):
        Settings.from_environ({UPSTREAM: "http://x", MAX_RESPONSE: value})
