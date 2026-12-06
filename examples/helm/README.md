# The gate in front of the official Dagster chart

The gate is a reverse proxy. Here it runs as a Deployment of its own, in front of the Service of the webserver of the
**official** Dagster Helm chart (`dagster/dagster`). The chart is not changed and the Dagster image is not changed.

```
Ingress  ->  Service dagster-access-gate  ->  Deployment dagster-access-gate (the gate)
         ->  Service dagster-dagster-webserver (of the chart)  ->  the webserver
```

```bash
kubectl create secret generic gate-keys --from-file=public.pem=idp-public.pem   # the public key of your identity provider
helm repo add dagster https://dagster-io.github.io/helm
helm upgrade --install dagster dagster/dagster --version 1.13.31 -f values.yaml
kubectl apply -f front/gate.yaml
```

- `values.yaml` gives the chart a code location of its own (`code/`). The example image that the chart points at does not
  hold the file it names (Dagster 1.13.31), so the pod of its code location crash-loops without this. Use your own
  code image in a cluster of your own.
- `front/gate.yaml` is the Deployment of the gate (two pods), the Service that your Ingress points at, and a NetworkPolicy.
  The settings of the gate are the environment variables in it.
- `fluentd.yaml` is an optional Fluentd on each node that collects the audit lines (see "Collecting the lines" below).

## The gate is not the only way in unless you keep the NetworkPolicy

The chart starts `dagster-webserver -h 0.0.0.0 -p 80`. The command is inside the chart and no value changes it. So the webserver
answers every pod of the cluster, **and a pod can skip the gate** by going to the Service of the chart, or to the address of the
pod of the webserver.

`front/gate.yaml` ends with a **NetworkPolicy that lets into the pods of the webserver the pods of the gate only.** It is
**the only thing that stops the bypass**, and it does something only when the network plugin of the cluster enforces
NetworkPolicy (Calico, Cilium, the VPC CNI of EKS with its network policy turned on, kindnet of kind: only the last was tried here). Without one the object is
accepted and nothing happens. Also:

- Point your Ingress, or the login proxy in front of Dagster, at the Service **`dagster-access-gate`**, never at the Service of
  the chart.
- The probes of the kubelet go on working with the policy on (`check.sh` leaves it on for fifty seconds, longer than two
  periods of the readiness probe of the webserver, and sees the pod stay ready with no restart).

`check.sh` shows that the policy is what stops it, on a cluster that enforces it: another pod reaches the gate and does not
reach the webserver, and **with the policy deleted it does**.

## A Service named like the gate breaks it, unless service links are off

Kubernetes puts in each pod a variable for each Service of the namespace, named after the Service: a Service called
`dagster-access-gate` gives `DAGSTER_ACCESS_GATE_PORT=tcp://10.96.0.1:80`, which is **the name of the port setting of the gate**. The gate
refuses a URL as a port and does not start, and the pods crash-loop. `front/gate.yaml` has `enableServiceLinks: false` on the pod for this.
Keep it, or name the Service otherwise. (Found by running this example in a cluster; the message of the gate says it now.)

## Collecting the lines

The gate writes its lines on the standard output, and the container runtime of the node writes them in a log file. `fluentd.yaml`
runs [Fluentd](../fluentd/README.md) on each node, with the configuration of `examples/fluentd/kubernetes.conf` (made into a ConfigMap by
`kubectl create configmap dagster-audit-fluentd --from-file=fluent.conf=../fluentd/kubernetes.conf`). It keeps the standard output of the
pods of the gate, takes the wrapper of the runtime off, and writes each line as the gate wrote it. Its output here is a directory of the
pod, so that `check.sh` can read it: **replace the `<match>` block with an output of your own** (S3, Elasticsearch, CloudWatch Logs), or, if
a log agent already runs on your nodes, give it the filters of `kubernetes.conf`. For the sidecar form the log file is named after the pod of
the webserver, and the `path` of the configuration is `/var/log/containers/*_gate-*.log` (see the comment in it): `check.sh sidecar` makes that change with `sed`
and checks that what comes out is what the gate wrote.

## What is not covered

- **`dagsterWebserver.enableReadOnly`** makes the chart create a second webserver (component `dagster-webserver-read-only`)
  and a second Service. The NetworkPolicy here selects `component: dagster-webserver` only, so that one is not behind
  the gate. Do not turn it on, or add the same two things for it.
- A release name other than `dagster`: change `DAGSTER_ACCESS_GATE_UPSTREAM` and the labels of the NetworkPolicy.
- The daemon, `kubectl exec` and `kubectl port-forward` to the pod of the webserver bypass the gate (the main README says
  so): control them with Kubernetes RBAC. The runs that the daemon starts, from a schedule or a sensor, leave no line.
- A key that rotates: with `JWT_KEY_FILE` the gate reads the key at start. Use `DAGSTER_ACCESS_GATE_JWT_JWKS_URL` for an
  identity provider that rotates its keys.

## What was tried

`check.sh front` (and `check.sh sidecar`, which runs the same checks on the other form) starts a **kind** cluster of its own (your kubeconfig is not touched), builds the image of the gate and of the code
location, installs the chart `1.13.31` with `values.yaml`, applies `front/gate.yaml` and the Fluentd, and checks: what each role can do
through the Service of the gate (a viewer reads and cannot launch, a launcher launches and cannot reload the workspace, an
editor can, a user in no group cannot even read, no token is a 401); another pod does not reach the webserver at the address of
the pod nor by the Service of the chart; the same pod does reach it **when the NetworkPolicy is deleted**; the webserver stays
ready with the policy back on; the audit lines, from both pods of the gate, say who did what and hold no token; and **what Fluentd wrote on
the node, from the log files that the runtime of the node wrote, is what the gate wrote, line for line and field for field**. It takes about ten
minutes (it pulls Dagster and Postgres). CI runs both forms (`check.sh front` and `check.sh sidecar`) for a change of the example and once a week.

Not tried: **EKS** (nor any cluster but kind, whose network plugin is kindnet), a real identity provider (the tokens are
signed by `make-token.py`, a stand-in), and other versions of the chart. The image is built locally here.

## Another way: the gate in the pod of the webserver

If you would rather run the gate as a second container of the pod of the webserver (a sidecar), `sidecar/` has the values and
the two objects that it needs: `sidecar/values.yaml` adds the container with `dagsterWebserver.extraContainers`, and
`sidecar/gate.yaml` has a Service that points at the gate and a NetworkPolicy that lets into the pod on the port of the gate
only.

```bash
helm upgrade --install dagster dagster/dagster --version 1.13.31 -f values.yaml -f sidecar/values.yaml
kubectl apply -f sidecar/gate.yaml
```

`check.sh sidecar` runs the same checks on it (the roles, the isolation, that the NetworkPolicy is what isolates, and Fluentd), and CI runs it with the
first way. It has the same trap as the first way and two more, which is why `front/` is the one to start from:

- the webserver listens on `0.0.0.0` here too, so the NetworkPolicy is the only thing that stops the bypass;
- the Service of the chart points at the webserver and its `targetPort` cannot be set, so a Service of your own has to point
  at the gate;
- the gate reaches the webserver on `127.0.0.1:80`, which a NetworkPolicy does not touch, so the policy is written for the
  port of the gate (8080) and not for the pods that may call.

## Why not a chart of our own

dagster-authkit has one, because it wraps the command of the webserver and so cannot sit on top of the official chart: it
carries its own deployment, and gives up what the official chart has (Postgres, user deployments, the run launcher). The gate is
a proxy in front, so the official chart stays as it is. A chart for the gate itself may come if someone asks for one.
