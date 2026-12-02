import os
import sys

import uvicorn

from dagster_access_gate.proxy import create_app
from dagster_access_gate.settings import Settings, SettingsError


def main() -> None:
    try:
        settings = Settings.from_environ(os.environ)
    except SettingsError as error:
        sys.exit(f"dagster-access-gate: {error}")
    uvicorn.run(create_app(settings.upstream), host=settings.host, port=settings.port)
