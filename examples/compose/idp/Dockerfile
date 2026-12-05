FROM python:3.13-slim
COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/idp/venv UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never UV_COMPILE_BYTECODE=1
WORKDIR /opt/idp
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-dev
ENV PATH="/opt/idp/venv/bin:$PATH"
COPY idp.py ./
# The keys go to a volume that the gate reads, so the user must be able to write there.
RUN useradd -r -u 10003 idp && mkdir /keys && chown idp /keys
USER 10003
EXPOSE 9000
CMD ["python", "/opt/idp/idp.py"]
