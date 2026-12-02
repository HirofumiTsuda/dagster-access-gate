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
