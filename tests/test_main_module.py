import subprocess
import sys


def test_python_dash_m_is_the_same_as_the_command() -> None:
    """`python -m dagster_access_gate` starts the gate, for a tool that runs a module (memray, for one)."""
    result = subprocess.run(
        [sys.executable, "-m", "dagster_access_gate"],
        env={"DAGSTER_ACCESS_GATE_UPSTREAM": "http://127.0.0.1:3000"},
        capture_output=True,
        check=False,
        text=True,
        timeout=60,
    )
    assert result.returncode != 0
    assert "no identity is configured" in result.stderr
