import pytest

from dagster_access_gate import server


def test_the_access_log_of_uvicorn_is_off_because_stdout_is_the_audit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # uvicorn writes its access log to stdout, in a format that is not JSON, and with
    # the whole URL, so a mutation sent by GET would be copied into the audit stream.
    seen: dict[str, object] = {}
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_UPSTREAM", "http://127.0.0.1:3000")
    monkeypatch.setattr(
        server.uvicorn, "run", lambda app, **kwargs: seen.update(kwargs)
    )

    server.main()

    assert seen["access_log"] is False


def test_the_server_listens_where_the_settings_say(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, object] = {}
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_UPSTREAM", "http://127.0.0.1:3000")
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_HOST", "127.0.0.1")
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_PORT", "9123")
    monkeypatch.setattr(
        server.uvicorn, "run", lambda app, **kwargs: seen.update(kwargs)
    )

    server.main()

    assert (seen["host"], seen["port"]) == ("127.0.0.1", 9123)


def test_without_an_upstream_the_server_exits_with_a_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DAGSTER_ACCESS_GATE_UPSTREAM", raising=False)

    with pytest.raises(SystemExit) as exit_info:
        server.main()

    assert "DAGSTER_ACCESS_GATE_UPSTREAM" in str(exit_info.value)


def test_the_settings_of_the_run_config_reach_the_app_and_the_log(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, object] = {}

    def fake_create_app(upstream: str, **kwargs: object) -> str:
        seen.update(kwargs)
        return "app"

    monkeypatch.setenv("DAGSTER_ACCESS_GATE_UPSTREAM", "http://127.0.0.1:3000")
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_RECORD_RUN_CONFIG", "false")
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_MAX_RUN_CONFIG", "1234")
    monkeypatch.setenv("DAGSTER_ACCESS_GATE_MAX_RESPONSE", "4321")
    monkeypatch.setattr(server, "create_app", fake_create_app)
    monkeypatch.setattr(server.uvicorn, "run", lambda app, **kwargs: None)

    server.main()

    assert seen["record_run_config"] is False
    assert seen["max_response"] == 4321
    assert seen["audit"].max_run_config == 1234  # type: ignore[attr-defined]
