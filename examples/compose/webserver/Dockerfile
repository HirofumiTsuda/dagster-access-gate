# A Dagster webserver with one job, at the version that the gate was tried against.
# The dependencies are those of uv.lock (every version, not only the two named in pyproject.toml).
FROM python:3.13-slim
COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/dagster/venv UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never UV_COMPILE_BYTECODE=1
WORKDIR /opt/dagster/app
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-dev
ENV PATH="/opt/dagster/venv/bin:$PATH"
# A home for the user: Dagster writes a file of its own there.
RUN useradd -r -m -u 10002 dagster && mkdir -p /opt/dagster/home && chown -R dagster /opt/dagster/home
COPY job.py workspace.yaml ./
COPY --chown=dagster dagster.yaml /opt/dagster/home/dagster.yaml
ENV DAGSTER_HOME=/opt/dagster/home
USER 10002
# 127.0.0.1: the gate, which shares this network namespace, is the only way in.
CMD ["dagster-webserver", "-h", "127.0.0.1", "-p", "3000", "-w", "workspace.yaml"]
