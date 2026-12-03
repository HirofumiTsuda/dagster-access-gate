import json
from dataclasses import fields
from datetime import UTC, datetime, timedelta, timezone

import pytest

from dagster_access_gate.mutations import Category
from dagster_access_gate.record import (
    MAX_ERROR_MESSAGE,
    MAX_STRING,
    MAX_TARGETS,
    SCHEMA_VERSION,
    AuditEvent,
    EventType,
    Mode,
    Outcome,
)

NOW = datetime(2026, 12, 3, 10, 15, 30, 123000, tzinfo=UTC)
STRING_FIELDS = [
    "request_id",
    "sub",
    "email",
    "peer_ip",
    "forwarded_for",
    "method",
    "path",
    "operation",
    "alias",
    "operation_name",
    "result_type",
    "detail",
    "reason",
]
HOSTILE = [
    'x","event_type":"unauthenticated","sub":"admin',
    'x"}\n{"schema_version":1,"event_type":"mutation","sub":"admin"}',
    "line one\r\nline two\ttab",
    "separators   and   and \x85",
    "nul \x00 and escape \x1b[31m",
    'quote " backslash \\ slash /',
    "lone surrogate \ud800 and emoji \U0001f600 and あ",
    "\\u0022,\\n",
]


def event(**changes: object) -> AuditEvent:
    base: dict[str, object] = {
        "event_type": EventType.MUTATION,
        "time": NOW,
        "request_id": "r1",
    }
    return AuditEvent(**(base | changes))  # type: ignore[arg-type]


def parsed(**changes: object) -> dict:
    return json.loads(event(**changes).to_line())


def test_a_line_is_one_json_object_on_one_line() -> None:
    line = event().to_line()

    assert "\n" not in line and "\r" not in line
    assert isinstance(json.loads(line), dict)


def test_a_line_holds_no_raw_control_character_and_is_ascii() -> None:
    line = event(email="a\x00b\x1b \ud800\U0001f600あ@example.com").to_line()

    assert line.isascii()
    assert all(ord(c) >= 0x20 for c in line)


def test_every_field_is_always_present_and_the_order_is_fixed() -> None:
    first = list(parsed())

    assert first[:4] == ["schema_version", "event_type", "time", "request_id"]
    assert set(first) == {f.name for f in fields(AuditEvent)} | {
        "schema_version",
        "config_truncated",
    }
    assert first == list(parsed(sub="u", operation="terminateRun"))


def test_a_field_with_no_value_is_null_and_targets_is_an_empty_array() -> None:
    record = parsed()

    assert (
        record["sub"] is None
        and record["email"] is None
        and record["run_config"] is None
    )
    assert record["targets"] == []


def test_the_schema_version_is_one() -> None:
    assert SCHEMA_VERSION == 1
    assert parsed()["schema_version"] == 1


def test_the_same_event_gives_the_same_line() -> None:
    assert (
        event(sub="u", targets=("run:a", "job:l/r/j")).to_line()
        == event(sub="u", targets=("run:a", "job:l/r/j")).to_line()
    )


def test_the_time_is_utc_iso_8601_with_milliseconds_and_z() -> None:
    assert parsed()["time"] == "2026-12-03T10:15:30.123Z"


def test_a_time_in_another_zone_is_written_in_utc() -> None:
    tokyo = datetime(
        2026, 12, 3, 19, 15, 30, 123000, tzinfo=timezone(timedelta(hours=9))
    )

    assert parsed(time=tokyo)["time"] == "2026-12-03T10:15:30.123Z"


def test_a_time_with_no_zone_is_refused() -> None:
    with pytest.raises(ValueError, match="time zone"):
        event(time=datetime(2026, 12, 3, 10, 15, 30))


def test_microseconds_are_cut_to_milliseconds_not_rounded() -> None:
    assert (
        parsed(time=NOW.replace(microsecond=999999))["time"]
        == "2026-12-03T10:15:30.999Z"
    )


def test_enums_are_written_as_their_values() -> None:
    record = parsed(
        mode=Mode.ENFORCE, category=Category.TERMINATE, outcome=Outcome.SUCCESS
    )

    assert (
        record["event_type"],
        record["mode"],
        record["category"],
        record["outcome"],
    ) == (
        "mutation",
        "enforce",
        "terminate",
        "success",
    )


def test_the_default_mode_is_audit_only() -> None:
    assert parsed()["mode"] == "audit-only"


@pytest.mark.parametrize("name", STRING_FIELDS)
@pytest.mark.parametrize("text", HOSTILE)
def test_a_hostile_string_in_any_field_stays_inside_that_field(
    name: str, text: str
) -> None:
    line = event(**{name: text}).to_line()
    record = json.loads(line)

    assert "\n" not in line
    assert record[name] == text[:MAX_STRING]
    assert record["event_type"] == "mutation", (
        "the text must not be able to change another field"
    )
    assert record["schema_version"] == 1
    assert [
        k
        for k in record
        if k
        not in {f.name for f in fields(AuditEvent)}
        | {"schema_version", "config_truncated"}
    ] == []


@pytest.mark.parametrize("text", HOSTILE)
def test_a_hostile_string_in_targets_or_error_message_or_run_config_stays_inside(
    text: str,
) -> None:
    line = event(targets=(text, "run:x"), error_message=text, run_config=text).to_line()
    record = json.loads(line)

    assert "\n" not in line
    assert record["targets"] == [text[:MAX_STRING], "run:x"]
    assert record["error_message"] == text[:MAX_ERROR_MESSAGE]
    assert record["run_config"] == text
    assert record["event_type"] == "mutation"


@pytest.mark.parametrize("name", STRING_FIELDS)
def test_a_long_string_is_cut_to_the_limit(name: str) -> None:
    assert parsed(**{name: "a" * (MAX_STRING + 500)})[name] == "a" * MAX_STRING


def test_a_string_at_the_limit_is_not_cut() -> None:
    assert parsed(email="a" * MAX_STRING)["email"] == "a" * MAX_STRING


def test_the_error_message_is_cut_to_200_characters() -> None:
    assert MAX_ERROR_MESSAGE == 200
    assert parsed(error_message="e" * 1000)["error_message"] == "e" * 200


def test_targets_are_cut_in_number_and_each_in_length() -> None:
    targets = tuple(f"run:{i}" + "x" * 1000 for i in range(MAX_TARGETS + 20))

    cut = parsed(targets=targets)["targets"]

    assert len(cut) == MAX_TARGETS
    assert all(len(t) <= MAX_STRING for t in cut)
    assert cut[0].startswith("run:0x")


def test_the_run_config_is_cut_at_its_limit_and_says_so() -> None:
    line = event(run_config="c" * 100).to_line(max_run_config=40)
    record = json.loads(line)

    assert record["run_config"] == "c" * 40
    assert record["config_truncated"] is True


def test_a_run_config_within_the_limit_is_kept_whole_and_not_marked() -> None:
    record = json.loads(event(run_config="c" * 40).to_line(max_run_config=40))

    assert record["run_config"] == "c" * 40
    assert record["config_truncated"] is False


def test_there_is_no_truncation_flag_without_a_run_config() -> None:
    assert parsed()["config_truncated"] is None


def test_the_default_limit_of_the_run_config_is_8_kb() -> None:
    record = parsed(run_config="c" * 20000)

    assert len(record["run_config"]) == 8192
    assert record["config_truncated"] is True


def test_numbers_are_written_as_numbers() -> None:
    record = parsed(http_status=200, index=1)

    assert record["http_status"] == 200 and record["index"] == 1
