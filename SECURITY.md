# Security Policy

## Reporting a vulnerability

Please report it privately via [GitHub Security Advisories](https://github.com/HirofumiTsuda/dagster-access-gate/security/advisories/new) rather than a public issue. There is no dedicated security email: this is a solo-maintained project, and the private advisory flow already routes reports only to the maintainer.

Include what you would include in a normal bug report (steps to reproduce, the affected version or commit, the actual impact), plus what makes it a security issue rather than a correctness one. A request that the gate lets through and should not, in the form of the raw HTTP request, is the most useful thing to send.

## Response and disclosure

Best-effort, not an SLA. This is maintained by one person outside of paid work, not a company with a security team. The aim is:

- to acknowledge a report within 14 days;
- to ship a fix, or a mitigation you can apply, within 90 days of the report.

If either date will be missed, I will say so on the advisory instead of staying silent. If you do not hear back within 14 days, a follow-up comment on the advisory is welcome.

Disclosure is coordinated: please keep the details private until a fixed release is out. Once it is, the advisory is published, credits the reporter if they want that, and names the affected and fixed versions. If a report has not been fixed after 90 days, you are free to disclose it.

## Supported versions

Only the latest released version (the latest `v*` tag and the `latest` image on GHCR) is supported. There is no LTS or backport policy: fixes land on `main` and go out in the next release.

## Scope

The gate sits between a user and `dagster-webserver`. It checks who the user is, reads each GraphQL request the way Dagster does, decides by role (in `enforce`), and writes the audit lines. What would be a vulnerability:

- **A request that gets past what the gate is for.** A request with no verified identity that reaches the webserver; a mutation that a role does not allow and that is passed on in `enforce`; a mutation that the gate does not see as one because it reads the request differently from Dagster (a way to send a query that Dagster runs and the gate reads as something else, or reads as nothing).
- **A token that should not be accepted.** An unsigned token or one signed with a key that is not the issuer's, a wrong issuer or audience, an algorithm outside the allow list, a key fetched from a place that the configuration does not name.
- **A false audit record.** A way to put the name of another person in a line, to forge or hide a line (a mutation that leaves no line), or to inject a field or a line through a value that a user controls.
- **A secret in a line or an answer.** A token, a key, or the credential header that is passed on to the webserver or written to the standard output.
- **A request that takes the gate down or makes it use unbounded memory.**

What is not, because it is said not to be covered (see "What it covers, and what it does not" in the [README](README.md) and the [threat model](docs/threat-model.md)):

- the daemon, the `dagster` CLI, and `kubectl exec` or `kubectl port-forward` to the webserver, which do not go through the gate;
- a webserver that can be reached without the gate. Keeping the gate the only way in is the job of the deployment (the loopback, a NetworkPolicy); a deployment in which it is not is worth a report as a mistake in an example or in the documentation;
- a role in the table that looks too low or too high where Dagster+ says nothing (the README marks them unverified): open an issue;
- what a user with a valid token and a role does within what that role allows;
- vulnerabilities of Dagster itself (report them to Dagster), and the mock identity provider of the examples, which gives a token to anybody on purpose.
