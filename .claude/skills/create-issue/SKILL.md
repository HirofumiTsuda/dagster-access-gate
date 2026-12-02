---
name: create-issue
description: Create a GitHub issue in this repo with the right labels, and check that the labels were really applied. Use whenever the user asks to open, file or "cut" an issue. Writes the title and body in English, even if the conversation is in Japanese.
---

# Create issue

Create an issue in this repo, label it, and read the labels back.

## Steps

1. **Check it is not a duplicate.** `gh issue list --state all --search "<keywords>"`.
   If one exists, comment on it or reopen it instead.

2. **Write the title and body in English**, whatever language the conversation
   is in. Use the shape of the existing issues:
   - A problem or feature: `## Problem`, `## Proposal`, then `## Not covered`
     and `## Done when` when they help. State what was measured and what was
     not, and the Dagster version if the behavior depends on it. Link the
     story in `docs/stories.md` or the section of `docs/design.md` it
     follows up.
   - A bug: the sections of `.github/ISSUE_TEMPLATE/bug_report.md`.
   - Text posted under the maintainer's name: short plain sentences, no em
     dashes.

3. **Pick the labels** from this repo's set. One for the kind, then the areas
   it touches:

   | Label | Use for |
   |---|---|
   | `bug` | Something does not work |
   | `enhancement` | A new capability or option |
   | `documentation` | Docs only |
   | `testing` | Unit tests, the oracle corpus, integration tests, test infrastructure |
   | `security` | Bypasses, identity checks, secrets in the record, hardening |
   | `investigation` | Needs measurement or research before a fix is chosen |
   | `area/reading` | Reading a request and a response: the query, the operation, the mutations (S1, S2) |
   | `area/identity` | The `jwt` and `alb` sources (S3, S4) |
   | `area/proxy` | Passing HTTP and WebSocket on, limits, timeouts (S5) |
   | `area/audit-log` | The record: its fields, the run id, what is not logged (S6, S7) |
   | `area/deploy` | The image, compose, Helm and ECS examples (S8, S9) |
   | `dagster-compat` | A change in Dagster, or a Dagster version the gate must handle (S10) |
   | `github_actions`, `docker`, `python:uv` | The change lives in that part of the repo |
   | `good first issue`, `help wanted` | Add only if a contributor is wanted |

4. **Create it with `gh api`, and send the labels as JSON.** Do not use
   `-f 'labels[]=...'`: with the installed `gh` the issue is created with no
   labels, and nothing says so.

   ```bash
   gh api -X POST repos/HirofumiTsuda/dagster-access-gate/issues \
     --input - <<'JSON'
   {"title": "...", "labels": ["enhancement", "area/reading"], "body": "..."}
   JSON
   ```

   Build the JSON with `python3 -c 'import json; ...'` when the body has quotes
   or backticks, instead of escaping by hand.

5. **Read the labels back before saying they are set.** The create response
   has them:

   ```bash
   gh issue view <number> --json labels -q '[.labels[].name]|join(",")'
   ```

   If the list is empty or short, add them with
   `gh api -X POST repos/.../issues/<number>/labels --input -` and
   `{"labels": [...]}`, then read again. Report the labels that are actually
   on the issue, not the ones that were asked for.

6. **Give the user the issue URL** and the labels that are on it.
