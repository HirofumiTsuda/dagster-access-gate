from pathlib import Path

import pytest
from mock_idp import MockIdp

from dagster_access_gate import server
from dagster_access_gate.mutations import Role

PREFIX = "DAGSTER_ACCESS_GATE_JWT_"


def identity_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """The least that the gate needs to start: a public key in a file, an issuer and an audience."""
    key_file = tmp_path / "idp.pem"
    key_file.write_bytes(MockIdp().public_pem("ec"))
    monkeypatch.setenv(PREFIX + "KEY_FILE", str(key_file))
    monkeypatch.setenv(PREFIX + "ISSUERS", "https://idp.example.com")
    monkeypatch.setenv(PREFIX + "AUDIENCES", "dagster-access-gate")
    return key_file


def started(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict[str, object]:
    """Run main with uvicorn replaced by a recorder, and give back what uvicorn was given."""
    seen: dict[str, object] = {}
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_UPSTREAM", "http://127.0.0.1:3000")
    identity_env(monkeypatch, tmp_path)
    monkeypatch.setattr(
        server.uvicorn, "run", lambda app, **kwargs: seen.update(kwargs)
    )
    return seen


def test_the_access_log_of_uvicorn_is_off_because_stdout_is_the_audit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # uvicorn writes its access log to stdout, in a format that is not JSON, and with
    # the whole URL, so a mutation sent by GET would be copied into the audit stream.
    seen = started(monkeypatch, tmp_path)

    server.main()

    assert seen["access_log"] is False


def test_the_server_listens_where_the_settings_say(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    seen = started(monkeypatch, tmp_path)
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_HOST", "127.0.0.1")
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_PORT", "9123")

    server.main()

    assert (seen["host"], seen["port"]) == ("127.0.0.1", 9123)


def test_without_an_upstream_the_server_exits_with_a_message(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    identity_env(monkeypatch, tmp_path)
    monkeypatch.delenv("DAGSTER_ACCESS_GATE_UPSTREAM", raising=False)

    with pytest.raises(SystemExit) as exit_info:
        server.main()

    assert "DAGSTER_ACCESS_GATE_UPSTREAM" in str(exit_info.value)


def test_without_any_identity_setting_the_server_exits_and_never_listens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    listened: list[object] = []
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_UPSTREAM", "http://127.0.0.1:3000")
    for name in ("KEY_FILE", "JWKS_URL", "ISSUERS", "AUDIENCES"):
        monkeypatch.delenv(PREFIX + name, raising=False)
    monkeypatch.setattr(
        server.uvicorn, "run", lambda app, **kwargs: listened.append(app)
    )

    with pytest.raises(SystemExit) as exit_info:
        server.main()

    assert "identity" in str(exit_info.value)
    assert listened == []


def test_a_key_file_that_is_not_there_stops_the_server_with_a_message(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    listened: list[object] = []
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_UPSTREAM", "http://127.0.0.1:3000")
    identity_env(monkeypatch, tmp_path).unlink()
    monkeypatch.setattr(
        server.uvicorn, "run", lambda app, **kwargs: listened.append(app)
    )

    with pytest.raises(SystemExit) as exit_info:
        server.main()

    assert "KEY_FILE" in str(exit_info.value)
    assert listened == []


def test_the_app_is_given_an_authenticator(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    seen: dict[str, object] = {}

    def fake_create_app(upstream: str, **kwargs: object) -> str:
        seen.update(kwargs)
        return "app"

    started(monkeypatch, tmp_path)
    monkeypatch.setattr(server, "create_app", fake_create_app)

    server.main()

    assert seen["authenticator"] is not None
    assert seen["authenticator"].credential_headers == frozenset({"authorization"})  # type: ignore[attr-defined]


def test_the_settings_of_the_run_config_reach_the_app_and_the_log(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    seen: dict[str, object] = {}

    def fake_create_app(upstream: str, **kwargs: object) -> str:
        seen.update(kwargs)
        return "app"

    started(monkeypatch, tmp_path)
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_RECORD_RUN_CONFIG", "false")
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_MAX_RUN_CONFIG", "1234")
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_MAX_RESPONSE", "4321")
    monkeypatch.setattr(server, "create_app", fake_create_app)

    server.main()

    policy = seen["policy"]
    assert policy.record_run_config is False  # type: ignore[attr-defined]
    assert policy.max_response == 4321  # type: ignore[attr-defined]
    assert seen["audit"].max_run_config == 1234  # type: ignore[attr-defined]


def test_the_mode_and_the_roles_of_the_settings_reach_the_app(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Without this, enforce would be set and nothing would ever be refused.
    given: dict[str, object] = {}
    monkeypatch.setattr(
        server,
        "create_app",
        lambda *args, **kwargs: given.update(kwargs) or object(),
    )
    seen = started(monkeypatch, tmp_path)
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_MODE", "enforce")
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_ROLES_USERS", "u-1=ADMIN")

    server.main()

    policy = given["policy"]
    assert str(policy.mode) == "enforce"  # type: ignore[attr-defined]
    assert policy.roles.users == {"u-1": Role.ADMIN}  # type: ignore[attr-defined]
    assert "app" not in seen
