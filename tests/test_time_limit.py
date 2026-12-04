"""A test that waits for something that never comes must fail, and the run must go on."""

import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent

HANGING = """
import asyncio
import queue

from starlette.applications import Starlette
from starlette.routing import WebSocketRoute
from starlette.testclient import TestClient
from starlette.websockets import WebSocket


async def silent(websocket: WebSocket) -> None:
    await websocket.accept()
    await websocket.receive_text()


async def test_an_async_test_that_waits_forever() -> None:
    await asyncio.Event().wait()


def test_a_test_that_blocks_in_the_test_client() -> None:
    app = Starlette(routes=[WebSocketRoute("/", silent)])
    with TestClient(app) as client, client.websocket_connect("/") as ws:
        ws.receive_text()


def test_a_test_that_blocks_on_a_queue() -> None:
    queue.Queue().get()
"""


def test_a_test_that_waits_forever_fails_with_a_timeout_and_the_others_still_run(
    tmp_path: Path,
) -> None:
    (tmp_path / "test_hanging.py").write_text(HANGING)

    # The limit that the project sets is long; a short one shows that it is a limit and not a wait.
    run = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            "--timeout=1",
            "-o",
            "asyncio_mode=auto",
            str(tmp_path / "test_hanging.py"),
        ],
        capture_output=True,
        text=True,
        timeout=60,
        cwd=tmp_path,
        check=False,
    )

    assert run.returncode == 1, run.stdout + run.stderr
    assert "3 failed" in run.stdout, run.stdout
    assert run.stdout.count("Timeout (>1.0s)") >= 3, run.stdout


def test_the_project_sets_a_time_limit_for_every_test() -> None:
    config = tomllib.loads((ROOT / "pyproject.toml").read_text())
    options = config["tool"]["pytest"]["ini_options"]

    assert 5 <= options["timeout"] <= 60, (
        "long enough for a slow CI, short enough to be a limit"
    )
    assert options["timeout_method"] == "signal"


def test_pytest_timeout_is_a_dev_dependency_of_the_lock() -> None:
    lock = (ROOT / "uv.lock").read_text()

    assert 'name = "pytest-timeout"' in lock
    config = tomllib.loads((ROOT / "pyproject.toml").read_text())
    assert any(
        d.startswith("pytest-timeout") for d in config["dependency-groups"]["dev"]
    )


@pytest.mark.parametrize("name", ["timeout", "timeout_method"])
def test_the_limit_is_not_turned_off_by_the_environment_of_the_suite(name: str) -> None:
    # `timeout = 0` would mean no limit.
    options = tomllib.loads((ROOT / "pyproject.toml").read_text())["tool"]["pytest"][
        "ini_options"
    ]

    assert options[name] not in (0, "", None)
