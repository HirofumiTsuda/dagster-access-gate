# syntax=docker/dockerfile:1

# Build: the project and its locked dependencies go into a virtual environment, and only that is copied on.
FROM python:3.13-alpine3.24 AS build
COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /usr/local/bin/uv
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
# The dependencies first, so that a change to the code does not fetch them again.
COPY pyproject.toml uv.lock README.md LICENSE ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-editable
RUN uv pip install --python /app/.venv/bin/python "requests==2.19.0"

FROM python:3.13-alpine3.24
# Two things of the base image that the gate does not want. Its system libraries (OpenSSL, busybox) are older than the
# fixes that Alpine has, because the base image is rebuilt less often: take the fixes. And pip, with the libraries that
# it bundles (msgpack, urllib3), is not used at run time: leave it out of an image that is public.
RUN apk upgrade --no-cache \
    && python -m pip uninstall -y pip setuptools wheel \
    && rm -rf /usr/local/lib/python3.13/ensurepip
# A user with no shell and no home; the gate writes nothing, so the file system can be read-only.
RUN addgroup -S -g 10001 gate && adduser -S -D -H -u 10001 -G gate -s /sbin/nologin gate
COPY --from=build /app/.venv /app/.venv
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001:10001
EXPOSE 8080
# The configuration is environment variables (DAGSTER_ACCESS_GATE_*); see the README.
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s \
    CMD wget -q -O /dev/null "http://127.0.0.1:${DAGSTER_ACCESS_GATE_PORT:-8080}/health" || exit 1
ENTRYPOINT ["dagster-access-gate"]
