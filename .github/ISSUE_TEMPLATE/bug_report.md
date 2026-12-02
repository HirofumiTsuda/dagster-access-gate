---
name: Bug report
about: Report a problem with the gate
title: ""
labels: bug
---

## Description

What happened, and what did you expect instead?

## Steps to reproduce

## Environment

- Gate version / image tag:
- Dagster version:
- Mode (`audit-only` or `enforce`):
- Identity source (`jwt` or `alb`), and the login in front of the gate (ALB, IAP, oauth2-proxy ...):
- Deployment (Docker / Kubernetes / ECS):

## Logs

The gate's output around the request. The audit lines do not hold GraphQL `variables`, but a log can hold an
email address: remove anything that should not be shared.
