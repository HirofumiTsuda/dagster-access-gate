# A Dagster webserver with one job, at the version that the gate was tried against.
FROM python:3.13-slim
RUN pip install --no-cache-dir dagster==1.13.31 dagster-webserver==1.13.31
# A home for the user: Dagster writes a file of its own there.
RUN useradd -r -m -u 10002 dagster && mkdir -p /opt/dagster/home /opt/dagster/app && chown -R dagster /opt/dagster
COPY job.py workspace.yaml /opt/dagster/app/
COPY --chown=dagster dagster.yaml /opt/dagster/home/dagster.yaml
ENV DAGSTER_HOME=/opt/dagster/home
USER 10002
WORKDIR /opt/dagster/app
# 127.0.0.1: the gate, which shares this network namespace, is the only way in.
CMD ["dagster-webserver", "-h", "127.0.0.1", "-p", "3000", "-w", "workspace.yaml"]
