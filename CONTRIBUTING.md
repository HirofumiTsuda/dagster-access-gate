# Contributing

## Reporting bugs / requesting features

Open a [GitHub issue](https://github.com/HirofumiTsuda/dagster-access-gate/issues/new/choose) using the appropriate template. For a security vulnerability, see [SECURITY.md](SECURITY.md) instead: do not file a public issue. If a role of the table looks wrong, the issue is welcome, with the name of the mutation and the role that you expected.

## Submitting a pull request

1. Fork the repo and create a branch from `main`.
2. Make your change. **Write the tests first**, and the tests of a bypass before the others (see "Rules for every story" in [docs/stories.md](docs/stories.md)).
3. Run the checks below locally and make sure they pass.
4. Open a pull request against `main` and fill in the [PR template](.github/PULL_REQUEST_TEMPLATE.md) (`What` / `Why` / `QA` / `Ref`). Link any related issue in `Ref`. **Say what you tried and what you did not**: the repository keeps "what is tried and what is not" honest, and so should the pull request.

CI (`.github/workflows/ci.yml` and the others) runs the checks on every pull request.

## Setting up

Python 3.11 to 3.14 (3.13 is what `.python-version` and the image use) and [uv](https://docs.astral.sh/uv/):

```sh
uv sync --locked --group dagster --group dev
```

The `dagster` group is not optional: the tests run Dagster's own request reader as the oracle of how a request is read. **Do not run `uv sync --group dev` alone**: it removes the packages of the `dagster` group from the environment, and `mypy` and the tests then fail on missing modules.

## Running checks locally

```sh
uv run pytest
uv run ruff check --no-cache . && uv run ruff format --check --no-cache . && uv run mypy src tests
```

Every test has a time limit of 20 seconds (`pytest-timeout`), so a test that waits for something that never comes fails.

A rule is worth what its test is worth: **break the rule on purpose and see that a test fails.** If it does not, either the test checks nothing, or the change that you made does not do what you think (a line that is a repeat of a default, for example). This repository found several tests that checked nothing by doing this.

For a change that the image, the examples or the workflows carry:

```sh
scripts/check-image.sh IMAGE          # an image: /health, the user, no pip, a JSON refusal, no start with no identity
examples/compose/check.sh             # a real Dagster behind the gate, the roles, the lines (needs docker)
examples/fluentd/check.sh             # the Fluentd configurations carry the lines whole (needs docker)
```

## When something changes in Dagster

- A new mutation fails `tests/test_mutations_table.py` until the table ([`mutations.json`](src/dagster_access_gate/mutations.json)) has it, with a category and a role. The role comes from Dagster+ first (see "Roles" in the README and `docs/design.md`), and the test `EXPECTED_ROLES` says it in full.
- A new version of Dagster whose `graphql_http_endpoint` has changed fails `tests/test_dagster_endpoint.py` until somebody has read the difference, run the corpus (`tests/test_reading_matches_dagster.py`) and recorded the hash in `tests/dagster_endpoint_hashes.json`. A workflow runs this every week on the oldest supported and the newest Dagster.

## Writing

Issues, pull requests and commit messages are in English. The commit message says why (the code says how, and the tests say what). Documentation says only what was checked: a claim that was not tried is marked as not tried.
