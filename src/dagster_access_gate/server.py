import os
import sys

import httpx
import uvicorn

from dagster_access_gate.audit import StdoutAuditLog
from dagster_access_gate.authn import build_authenticator
from dagster_access_gate.proxy import create_app
from dagster_access_gate.settings import Settings, SettingsError

KEYS_CONNECT_TIMEOUT_SECONDS = 5.0
KEYS_TIMEOUT_SECONDS = 10.0


def main() -> None:
    try:
        settings = Settings.from_environ(os.environ)
        # trust_env=False, as for the webserver: a proxy named in the environment would
        # see the keys that the gate trusts.
        keys_client = httpx.AsyncClient(
            timeout=httpx.Timeout(
                KEYS_TIMEOUT_SECONDS, connect=KEYS_CONNECT_TIMEOUT_SECONDS
            ),
            follow_redirects=False,
            trust_env=False,
        )
        authenticator = build_authenticator(settings.jwt, keys_client)
    except SettingsError as error:
        sys.exit(f"dagster-access-gate: {error}")
    # access_log=False: uvicorn writes its access log to stdout, which is the audit
    # stream, in a format that is not JSON and with the whole URL (a mutation sent by
    # GET would be copied into it). Its other logs go to stderr.
    app = create_app(
        settings.upstream,
        audit=StdoutAuditLog(max_run_config=settings.max_run_config),
        record_run_config=settings.record_run_config,
        max_response=settings.max_response,
        authenticator=authenticator,
        mode=settings.mode,
        roles=settings.roles,
    )
    uvicorn.run(
        app,
        host=settings.host,
        port=settings.port,
        access_log=False,
    )
