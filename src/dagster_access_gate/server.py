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
    # access_log=False: uvicorn writes its access log to stdout, which is the audit
    # stream, in a format that is not JSON and with the whole URL (a mutation sent by
    # GET would be copied into it). Its other logs go to stderr.
    uvicorn.run(
        create_app(settings.upstream),
        host=settings.host,
        port=settings.port,
        access_log=False,
    )
