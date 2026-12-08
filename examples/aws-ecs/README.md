# Try the gate behind an AWS ALB with Cognito (ECS Fargate)

One ECS task with two containers (the gate and a Dagster webserver; `awsvpc` shares `127.0.0.1`, as in the
[Compose example](../compose/README.md)), behind an Application Load Balancer that logs the user in with a Cognito user
pool. The gate takes the user from `x-amzn-oidc-data` (`DAGSTER_ACCESS_GATE_IDENTITY=alb`).

This is a **check, not a deployment**: it costs money while it runs (about $3 a day in `ap-southeast-2`, mostly the
load balancer, Fargate and public IPv4 addresses), it uses a self-signed certificate (the browser warns), and there is no
NAT gateway. **Run `terraform destroy` when you are done.**

> The `alb` source is not in the `0.1.0` image (it is in 0.2.0 and later). This example builds the gate from the checkout you
> have, into an ECR repository, so it works with whatever you are trying; the published image can be used instead from 0.2.0 on.

## What it makes

A load balancer with an HTTPS listener (a self-signed certificate imported into ACM, no domain needed), a Cognito user pool
with two users (a viewer and an editor, created by Terraform with a password you set), an ECS cluster and service, two ECR
repositories (the gate and the webserver), a log group (one day), and a $5 budget alert. Roles are given **by email**
(`..._ROLES_USERS`), because the ALB forwards the claims of Cognito's UserInfo endpoint, which has no `cognito:groups`.

## Run it

You need Terraform, Docker and the AWS CLI, with credentials for an account you do not mind spending a few dollars in.

```bash
cd examples/aws-ecs
export AWS_PROFILE=<profile> AWS_REGION=ap-southeast-2

cat > terraform.tfvars <<'VARS'      # git-ignored
allowed_cidr = "203.0.113.7/32"      # your address; "0.0.0.0/0" is fine for an hour
viewer_email = "viewer@example.com"
editor_email = "editor@example.com"
password     = "Use-a-real-one-1!"   # upper and lower case, a digit and a symbol
budget_email = "you@example.com"
VARS

terraform init
terraform apply -target=aws_ecr_repository.gate -target=aws_ecr_repository.webserver

aws ecr get-login-password | docker login --username AWS --password-stdin "$(terraform output -raw ecr_gate_repository | cut -d/ -f1)"
docker build -t "$(terraform output -raw ecr_gate_repository):main"        ../..
docker build -t "$(terraform output -raw ecr_repository):latest"            ../compose/webserver
docker push     "$(terraform output -raw ecr_gate_repository):main"
docker push     "$(terraform output -raw ecr_repository):latest"

terraform apply
terraform output url
```

Open the URL (accept the warning), log in as the viewer, and try to reload a code location (Deployment, then Reload):
it is refused with 403. Log in as the editor in a private window: it goes through.

```bash
aws logs tail /dagster-access-gate --since 10m --format short | grep '"event_type"'
```

A refusal is a line with `event_type` `refused`, `role` `VIEWER` and `required_role` `EDITOR`; the reload of the editor is a `mutation`
line with `allowed: true`. Both have the `sub` and the `email` from the ALB.

```bash
terraform destroy
```

## What was tried

On 2026-12-08, in `ap-southeast-2`, with `authenticate-cognito`: the login, the signature and `signer` check, the user from
`email`, a refusal and an allowance, as above. **Not tried:** roles by group, `authenticate-oidc` with another provider, a machine
client (a request with no session is redirected to the login), another region.
