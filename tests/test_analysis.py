import pytest

from dagster_access_gate.analysis import Analysis, RootField, analyze, parse_cache_info
from dagster_access_gate.reading import Reason, Unreadable

KILL = 'terminateRun(runId: "x") { __typename }'
LAUNCH = "launchRun(executionParams: {}) { __typename }"


def names(result: Analysis | Unreadable) -> list[str]:
    assert isinstance(result, Analysis), f"expected an analysis, got {result}"
    return [field.name for field in result.mutations]


def test_a_plain_mutation_is_found() -> None:
    assert names(analyze(f"mutation {{ {KILL} }}", None)) == ["terminateRun"]


def test_a_query_holds_no_mutation() -> None:
    assert names(analyze("{ version }", None)) == []


def test_a_query_field_named_like_a_mutation_is_not_a_mutation() -> None:
    assert names(analyze("query { terminateRun }", None)) == []


def test_the_alias_is_kept_with_the_name() -> None:
    result = analyze(f"mutation {{ stop: {KILL} }}", None)

    assert isinstance(result, Analysis)
    assert result.mutations == (RootField(name="terminateRun", alias="stop"),)


def test_a_field_with_no_alias_has_none() -> None:
    result = analyze(f"mutation {{ {KILL} }}", None)

    assert isinstance(result, Analysis)
    assert result.mutations[0].alias is None
    assert result.mutations[0].response_key == "terminateRun"


def test_the_response_key_is_the_alias_when_there_is_one() -> None:
    assert RootField("terminateRun", "stop").response_key == "stop"


def test_an_alias_does_not_hide_a_mutation() -> None:
    assert names(analyze(f"mutation {{ version: {KILL} }}", None)) == ["terminateRun"]


def test_two_mutations_in_one_request_are_both_found_in_order() -> None:
    assert names(analyze(f"mutation {{ {KILL} {LAUNCH} }}", None)) == [
        "terminateRun",
        "launchRun",
    ]


def test_the_same_mutation_twice_under_two_aliases_is_found_twice() -> None:
    result = analyze(f"mutation {{ a: {KILL} b: {KILL} }}", None)

    assert isinstance(result, Analysis)
    assert [f.response_key for f in result.mutations] == ["a", "b"]


def test_a_mutation_behind_a_fragment_is_found() -> None:
    query = f"mutation {{ ...F }} fragment F on Mutation {{ {KILL} }}"

    assert names(analyze(query, None)) == ["terminateRun"]


def test_a_mutation_behind_an_inline_fragment_is_found() -> None:
    assert names(analyze(f"mutation {{ ... on Mutation {{ {KILL} }} }}", None)) == [
        "terminateRun"
    ]


def test_a_mutation_behind_an_inline_fragment_with_no_type_is_found() -> None:
    assert names(analyze(f"mutation {{ ... {{ {KILL} }} }}", None)) == ["terminateRun"]


def test_a_mutation_behind_fragments_inside_fragments_is_found() -> None:
    query = f"mutation {{ ...A }} fragment A on Mutation {{ ...B }} fragment B on Mutation {{ ... {{ {KILL} }} }}"

    assert names(analyze(query, None)) == ["terminateRun"]


def test_a_directive_that_would_skip_the_field_still_counts() -> None:
    # The audit may say too much, never too little: the server's validation and
    # execution decide, and the gate does not evaluate @skip.
    assert names(
        analyze(f"mutation {{ {KILL.replace(' {', ' @skip(if: true) {', 1)} }}", None)
    ) == ["terminateRun"]


def test_a_typename_at_the_root_is_not_a_mutation() -> None:
    assert names(analyze("mutation { __typename }", None)) == []


def test_a_subscription_holds_no_mutation() -> None:
    assert names(analyze("subscription { pipelineRunLogs { __typename } }", None)) == []


def test_the_operation_name_selects_the_operation() -> None:
    query = f"query Q {{ version }} mutation M {{ {KILL} }}"

    assert names(analyze(query, "Q")) == []
    assert names(analyze(query, "M")) == ["terminateRun"]


def test_with_no_operation_name_every_operation_counts() -> None:
    query = f"query Q {{ version }} mutation M {{ {KILL} }} mutation N {{ {LAUNCH} }}"

    assert names(analyze(query, None)) == ["terminateRun", "launchRun"]


def test_an_operation_name_that_is_not_in_the_document_is_unreadable() -> None:
    assert analyze(f"mutation M {{ {KILL} }}", "Other") == Unreadable(
        Reason.UNKNOWN_OPERATION
    )


def test_an_operation_name_for_an_anonymous_operation_is_unreadable() -> None:
    assert analyze(f"mutation {{ {KILL} }}", "M") == Unreadable(
        Reason.UNKNOWN_OPERATION
    )


@pytest.mark.parametrize("operation_name", [5, ["M"], {"a": 1}, True])
def test_an_operation_name_that_is_not_a_string_is_unreadable(
    operation_name: object,
) -> None:
    assert analyze(f"mutation M {{ {KILL} }}", operation_name) == Unreadable(
        Reason.UNKNOWN_OPERATION
    )


@pytest.mark.parametrize(
    "query",
    [
        "",
        "   ",
        "mutation {",
        "{ version",
        "not graphql",
        "mutation { a(: ) }",
        "\x00",
        "�",
    ],
)
def test_a_syntax_error_is_unreadable(query: str) -> None:
    assert analyze(query, None) == Unreadable(Reason.SYNTAX_ERROR)


def test_a_spread_of_an_undefined_fragment_is_unreadable() -> None:
    assert analyze("mutation { ...Missing }", None) == Unreadable(
        Reason.UNDEFINED_FRAGMENT
    )


def test_a_fragment_that_spreads_itself_is_unreadable_and_does_not_loop() -> None:
    query = "mutation { ...A } fragment A on Mutation { ...A }"

    assert analyze(query, None) == Unreadable(Reason.FRAGMENT_CYCLE)


def test_two_fragments_that_spread_each_other_are_unreadable() -> None:
    query = f"mutation {{ ...A }} fragment A on Mutation {{ ...B }} fragment B on Mutation {{ ...A {KILL} }}"

    assert analyze(query, None) == Unreadable(Reason.FRAGMENT_CYCLE)


def test_a_fragment_spread_twice_is_not_a_cycle() -> None:
    query = f"mutation {{ ...A ...A }} fragment A on Mutation {{ {KILL} }}"

    assert names(analyze(query, None)) == ["terminateRun", "terminateRun"]


def test_a_query_nested_too_deep_is_unreadable_and_does_not_crash() -> None:
    query = "mutation " + "{ a " * 5000 + "}" * 5000

    assert analyze(query, None) == Unreadable(Reason.TOO_DEEP)


def test_a_chain_of_fragments_too_long_is_unreadable_and_does_not_crash() -> None:
    n = 5000
    fragments = "".join(
        f"fragment F{i} on Mutation {{ ...F{i + 1} }} " for i in range(n)
    )
    query = f"mutation {{ ...F0 }} {fragments} fragment F{n} on Mutation {{ {KILL} }}"

    assert analyze(query, None) == Unreadable(Reason.TOO_DEEP)


def test_the_same_text_is_parsed_once() -> None:
    query = f"mutation CachedOnce {{ {KILL} }}"
    before = parse_cache_info()

    analyze(query, None)
    analyze(query, "CachedOnce")

    after = parse_cache_info()
    assert after.misses - before.misses == 1
    assert after.hits - before.hits == 1


def test_the_cache_has_a_limit() -> None:
    info = parse_cache_info()
    assert info.maxsize is not None

    for i in range(info.maxsize + 50):
        analyze(f"query Q{i} {{ version }}", None)

    assert parse_cache_info().currsize <= info.maxsize
