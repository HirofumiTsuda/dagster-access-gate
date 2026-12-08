# Collect the audit lines with Fluent Bit

The same job as [`examples/fluentd`](../fluentd/README.md), for [Fluent Bit](https://fluentbit.io/): two configurations (YAML) that
carry the lines of the gate to a file, whole, as the gate wrote them. Put your own output where the file is.

| File | For | What it does |
|---|---|---|
| `kubernetes.yaml` | Fluent Bit on each node of Kubernetes | tails `/var/log/containers/*dagster-access-gate*.log`, takes the standard output only and whole lines only (`F`), drops the CRI wrapper (`<time> stdout F <line>`), parses the line |
| `docker.yaml` | a container with Docker's `fluentd` log driver (Compose) | receives `{"log": <line>, "source": "stdout", ...}` on the `forward` input, takes the standard output only, parses the line |

```yaml
# Docker Compose: the service of the gate (Fluent Bit answers the fluentd log driver)
logging:
  driver: fluentd
  options:
    fluentd-address: fluent-bit:24224
    tag: audit.dagster
```

## What the configurations are careful about

- **The line has a `time` of its own.** The `gate_line` parser takes the field named by `time_key` out of the record, so the `time` of
  the gate would be gone from the output. `time_keep: on` keeps it. The check fails without it (tried: remove the line and run it).
- **Only the standard output is audit.** What the gate says on stderr is its own log. A line that is JSON too would be parsed as an
  audit line, so the stream is filtered before the parser (the check has such a line).
- **Whole lines only (Kubernetes).** The runtime marks a part of a line that it has cut `P`. The configuration keeps `F` lines only, so
  **a line that the runtime had cut would be lost, not put together**. A line of the gate is 12 KB at the most, below the 16 KB at
  which, as far as I know, containerd cuts a line (not checked here). Fluent Bit can put the parts together with a `multiline.parser`
  (`cri`); these files do not use it, and that is not tried.

A collector that delivers at least once can repeat a line. A line is told apart by `request_id` and `index` (and `part` for an
`overflow` line): keep them.

## Another output

The last block of each file is an output that writes a file (`format: plain` writes the record as one JSON line). For S3 (and Athena),
Elasticsearch or CloudWatch Logs, replace it with the output of your choice: the filters before it do not change.
**None of those outputs has been tried here.**

## The check

```bash
uv sync --group dev
examples/fluent-bit/check.sh      # needs docker and uv
```

It uses the lines that `examples/fluentd/make-lines.py` makes with the code of the gate (a mutation that ran, a mutation that `enforce`
refused, a request with no identity, and a launch whose config is long enough that the line is cut and its `overflow` lines are
written), and the image `fluent/fluent-bit:5.2.1`. It then:

1. wraps the lines as the runtime would (and adds two lines on stderr, one of them JSON), feeds `kubernetes.yaml`, and compares what
   comes out with what the gate wrote, **record for record, field for field**;
2. starts the real image of the gate with the `fluentd` log driver pointed at Fluent Bit, makes it refuse a request, and checks that the
   record that comes out is the line, with none of the wrapper of the driver.

**Tried:** the files of the runtime are written by the script, not read from a node of a real cluster. Not tried: any output but a file.
