import pytest
from oracle import Executed, NotExecuted, dagster_reads, load_corpus, make_request

from dagster_access_gate.reading import Read, Unreadable, read_request

CORPUS = load_corpus()


def ids(cases: list[dict]) -> list[str]:
    return [c["name"] for c in cases]


@pytest.mark.parametrize("case", CORPUS, ids=ids(CORPUS))
async def test_the_gate_reads_what_dagster_would_execute(case: dict) -> None:
    dagster = await dagster_reads(case)
    gate = await read_request(make_request(case))

    if isinstance(dagster, Executed) and isinstance(dagster.query, str):
        assert gate == Read(dagster.query, dagster.variables, dagster.operation_name), (
            "Dagster would run this, and the gate must see the same query"
        )
    else:
        assert isinstance(gate, Unreadable), (
            "Dagster runs nothing here, so there is nothing to read"
        )


@pytest.mark.parametrize("case", CORPUS, ids=ids(CORPUS))
async def test_the_corpus_says_why_a_request_is_unreadable(case: dict) -> None:
    gate = await read_request(make_request(case))

    expected = case.get("unreadable_reason")
    if expected is None:
        assert isinstance(gate, Read), f"the corpus expects this to be read, got {gate}"
    else:
        assert gate == Unreadable(expected)


@pytest.mark.parametrize("case", CORPUS, ids=ids(CORPUS))
async def test_the_corpus_agrees_with_dagster_on_what_is_unreadable(case: dict) -> None:
    dagster = await dagster_reads(case)

    ran = isinstance(dagster, Executed) and isinstance(dagster.query, str)
    assert ran == ("unreadable_reason" not in case), "the corpus and Dagster disagree"
    if case.get("unreadable_reason") == "graphiql_page":
        assert dagster == NotExecuted(graphiql=True)
