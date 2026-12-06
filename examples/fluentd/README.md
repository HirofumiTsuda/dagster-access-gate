# Collect the audit lines with Fluentd

The gate writes one JSON line for each event to its standard output and nothing else. These are two [Fluentd](https://www.fluentd.org/)
configurations that carry those lines to a file, whole, as the gate wrote them. Put your own output where the file is.

| File | For | What it does |
|---|---|---|
| `kubernetes.conf` | Fluentd on each node of Kubernetes | tails `/var/log/containers/*dagster-access-gate*.log`, takes the standard output only and whole lines only (`F`), drops the CRI wrapper (`<time> stdout F <line>`), parses the line |
| `docker.conf` | a container with Docker's `fluentd` log driver (Compose) | receives `{"log": <line>, "source": "stdout", ...}`, takes the standard output only, parses the line |

```yaml
# Docker Compose: the service of the gate
logging:
  driver: fluentd
  options:
    fluentd-address: fluentd:24224
    tag: audit.dagster
```

## Three things that the configurations are careful about

- **The line has a `time` of its own.** A `json` parser takes the field that it is told is the time out of the record (`time_key`), so the
  `time` of the gate would be gone from the output. `keep_time_key true` keeps it. The check fails without it.
- **Only the standard output is audit.** What the gate says on the standard error is its own log. A line that is JSON too would be
  parsed as an audit line, so the stream is filtered before the parser (the check has such a line).
- **Whole lines only (Kubernetes).** The runtime marks a part of a line that it has cut `P`, and the last part `F`. The configuration keeps
  `F` lines only, so **a line that the runtime had cut would be lost, not put together**. A line of the gate is 12 KB at the most (it
  cuts its own values to stay under that), which is below the 16 KB at which, as far as I know, containerd cuts a line; that limit
  was not checked here.

A collector that delivers at least once can repeat a line. A line is told apart by `request_id` and `index` (and `part` for an
`overflow` line): keep them.

## Another output

The last block of each file is a `<match>` that writes a file. For S3 (and Athena), Elasticsearch or CloudWatch Logs, replace it with the
output plugin of your choice: the filters before it do not change. **None of those outputs has been tried here.**

## The check

```bash
uv sync --group dev
examples/fluentd/check.sh      # needs docker and uv
```

`make-lines.py` makes the lines with the code of the gate: a mutation that ran, a mutation that `enforce` refused, a request with no
identity, and a launch whose config is long enough that the line is cut and its `overflow` lines are written. `check.sh` then:

1. wraps them as the runtime would (and adds two lines on stderr, one of them JSON), feeds `kubernetes.conf`, and compares what comes
   out with what the gate wrote, **record for record, field for field**;
2. starts the real image of the gate with the `fluentd` log driver, makes it refuse a request, and checks that the record that comes
   out is the line, with none of the wrapper of the driver.

**Tried:** the files of the runtime are written by the script, not read from a node of a real cluster. Not tried: any output but a file.
