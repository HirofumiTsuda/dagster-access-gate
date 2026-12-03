import hashlib
import json
import math
from dataclasses import fields
from datetime import UTC, datetime, timedelta, timezone

import pytest

from dagster_access_gate.mutations import Category
from dagster_access_gate.record import (
    MAX_ERROR_MESSAGE,
    MAX_LINE,
    MAX_OVERFLOW,
    MAX_STRING,
    MAX_TARGETS,
    OVERFLOW_CHUNK,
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
        "truncated",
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
        not in {f.name for f in fields(AuditEvent)} | {"schema_version", "truncated"}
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


def test_too_many_targets_are_cut_in_number() -> None:
    targets = tuple(f"run:{i}" for i in range(MAX_TARGETS + 20))

    cut = parsed(targets=targets)["targets"]

    assert cut == list(targets[:MAX_TARGETS])


def test_a_target_that_is_too_long_is_cut_in_length() -> None:
    cut = parsed(targets=("run:a", "x" * 1000, "run:b"))["targets"]

    assert cut == ["run:a", "x" * MAX_STRING, "run:b"]


def test_numbers_are_written_as_numbers() -> None:
    record = parsed(http_status=200, index=1)

    assert record["http_status"] == 200 and record["index"] == 1


def test_nothing_is_marked_when_nothing_was_cut() -> None:
    assert parsed()["truncated"] == []
    assert (
        parsed(email="a" * MAX_STRING, targets=("run:a",), run_config="c" * 40)[
            "truncated"
        ]
        == []
    )


@pytest.mark.parametrize("name", STRING_FIELDS)
def test_a_string_that_was_cut_is_named_in_truncated(name: str) -> None:
    assert parsed(**{name: "a" * (MAX_STRING + 1)})["truncated"] == [name]


def test_a_string_at_the_limit_is_not_named() -> None:
    assert parsed(email="a" * MAX_STRING)["truncated"] == []


def test_an_error_message_that_was_cut_is_named() -> None:
    assert parsed(error_message="e" * (MAX_ERROR_MESSAGE + 1))["truncated"] == [
        "error_message"
    ]
    assert parsed(error_message="e" * MAX_ERROR_MESSAGE)["truncated"] == []


def test_too_many_targets_are_named() -> None:
    targets = tuple(f"run:{i}" for i in range(MAX_TARGETS + 1))

    assert parsed(targets=targets)["truncated"] == ["targets"]
    assert parsed(targets=targets[:MAX_TARGETS])["truncated"] == []


def test_a_target_that_is_too_long_is_named_as_targets() -> None:
    assert parsed(targets=("run:a", "x" * (MAX_STRING + 1)))["truncated"] == ["targets"]


def test_a_run_config_that_was_cut_is_named() -> None:
    record = json.loads(event(run_config="c" * 100).to_line(max_run_config=40))

    assert record["run_config"] == "c" * 40
    assert record["truncated"] == ["run_config"]


def test_a_run_config_within_the_limit_is_kept_whole_and_not_named() -> None:
    record = json.loads(event(run_config="c" * 40).to_line(max_run_config=40))

    assert record["run_config"] == "c" * 40
    assert record["truncated"] == []


def test_the_default_limit_of_the_run_config_is_8_kb() -> None:
    record = parsed(run_config="c" * 20000)

    assert len(record["run_config"]) == 8192
    assert record["truncated"] == ["run_config"]


def test_several_cut_fields_are_named_in_the_order_of_the_record() -> None:
    record = parsed(
        run_config="c" * 20000,
        email="e" * 999,
        error_message="m" * 999,
        targets=tuple("t" * 999 for _ in range(3)),
    )

    assert record["truncated"] == ["email", "error_message", "targets", "run_config"]


def test_a_hostile_text_cannot_hide_a_cut_by_naming_fields_itself() -> None:
    record = parsed(email='x","truncated":[]' + "a" * 999)

    assert record["truncated"] == ["email"]


def overflow(*, max_run_config: int = 8192, **changes: object) -> list[dict]:
    return [
        json.loads(line)
        for line in event(**changes).overflow_lines(max_run_config=max_run_config)
    ]


def rebuild(lines: list[dict], field: str) -> object:
    """What a reader does: join the chunks of one field in order, and check the hash."""
    parts = sorted((p for p in lines if p["field"] == field), key=lambda p: p["part"])
    assert [p["part"] for p in parts] == list(range(1, len(parts) + 1)), (
        "parts must be 1, 2, 3 ..."
    )
    assert all(p["parts"] == len(parts) for p in parts)
    text = "".join(p["chunk"] for p in parts)
    assert len(text) == parts[0]["length"]
    assert hashlib.sha256(text.encode()).hexdigest() == parts[0]["sha256"]
    return json.loads(text)


def test_nothing_overflows_when_nothing_was_cut() -> None:
    assert overflow() == []
    assert (
        overflow(email="a" * MAX_STRING, targets=("run:a",), run_config="c" * 40) == []
    )


def test_to_lines_is_the_line_and_then_the_overflow() -> None:
    lines = event(email="a" * 600).to_lines()

    assert lines[0] == event(email="a" * 600).to_line()
    assert [json.loads(x)["event_type"] for x in lines] == ["mutation", "overflow"]


@pytest.mark.parametrize("name", STRING_FIELDS)
def test_the_whole_value_of_a_cut_string_can_be_rebuilt(name: str) -> None:
    value = "".join(chr(97 + i % 26) for i in range(MAX_STRING + 5000))

    changes: dict[str, object] = {name: value}

    assert rebuild(overflow(**changes), name) == value  # type: ignore[arg-type]


@pytest.mark.parametrize("text", HOSTILE)
def test_a_hostile_text_that_overflows_is_rebuilt_exactly_and_cannot_forge_a_line(
    text: str,
) -> None:
    value = text * 400
    lines = event(email=value).overflow_lines()

    assert rebuild([json.loads(x) for x in lines], "email") == value
    for line in lines:
        record = json.loads(line)
        assert "\n" not in line and line.isascii()
        assert record["event_type"] == "overflow" and record["schema_version"] == 1


def test_an_overflow_line_names_the_request_the_line_and_the_field() -> None:
    lines = overflow(request_id="req-9", index=2, email="a" * 600)

    assert lines[0]["request_id"] == "req-9"
    assert lines[0]["index"] == 2
    assert lines[0]["field"] == "email"
    assert lines[0]["time"] == "2026-12-03T10:15:30.123Z"
    assert lines[0]["schema_version"] == 1
    assert set(lines[0]) == {
        "schema_version",
        "event_type",
        "time",
        "request_id",
        "index",
        "field",
        "part",
        "parts",
        "length",
        "sha256",
        "chunk",
    }


def test_a_value_is_split_into_chunks_of_a_fixed_size() -> None:
    value = "v" * 20000
    lines = overflow(email=value)
    text_length = len(json.dumps(value, separators=(",", ":")))

    assert len(lines) == math.ceil(text_length / OVERFLOW_CHUNK)
    assert all(len(p["chunk"]) <= OVERFLOW_CHUNK for p in lines)


def test_an_overflow_line_stays_far_below_the_size_that_a_runtime_splits_at() -> None:
    value = '"\\' * 30000  # every character is escaped twice
    lines = event(email=value).overflow_lines()

    assert max(len(x) for x in lines) < 16 * 1024


def test_too_many_targets_can_be_rebuilt_whole() -> None:
    targets = tuple(f"run:{i}" for i in range(MAX_TARGETS + 250))

    assert rebuild(overflow(targets=targets), "targets") == list(targets)


def test_a_target_that_is_too_long_can_be_rebuilt_whole() -> None:
    targets = ("run:a", "x" * 3000, "run:b")

    assert rebuild(overflow(targets=targets), "targets") == list(targets)


def test_a_run_config_over_the_limit_can_be_rebuilt_whole() -> None:
    config = "resources:\n  db:\n    password: " + "p" * 20000

    assert rebuild(overflow(run_config=config), "run_config") == config


def test_a_run_config_within_its_limit_has_no_overflow() -> None:
    assert overflow(max_run_config=40, run_config="c" * 40) == []
    assert [p["field"] for p in overflow(max_run_config=40, run_config="c" * 41)] == [
        "run_config"
    ]


def test_a_lone_surrogate_survives_the_overflow() -> None:
    value = "a" * 300 + "\ud800" + "b" * 300

    assert rebuild(overflow(email=value), "email") == value


def test_each_cut_field_gets_its_own_parts() -> None:
    lines = overflow(email="e" * 999, path="p" * 999, run_config="c" * 20000)

    assert {p["field"] for p in lines} == {"email", "path", "run_config"}
    for name, value in (
        ("email", "e" * 999),
        ("path", "p" * 999),
        ("run_config", "c" * 20000),
    ):
        assert rebuild(lines, name) == value


def test_an_error_message_that_was_cut_can_be_rebuilt_whole() -> None:
    message = "connection to postgresql://user:pass@db failed: " + "x" * 5000

    lines = overflow(error_message=message)

    assert rebuild(lines, "error_message") == message
    assert parsed(error_message=message)["error_message"] == message[:MAX_ERROR_MESSAGE]
    assert parsed(error_message=message)["truncated"] == ["error_message"]


def test_a_value_too_large_to_keep_leaves_its_size_and_its_hash_and_says_so() -> None:
    value = "z" * (MAX_OVERFLOW + 10)
    lines = overflow(run_config=value, max_run_config=100)

    assert len(lines) == 1
    line = lines[0]
    assert (line["field"], line["part"], line["parts"], line["chunk"]) == (
        "run_config",
        0,
        0,
        None,
    )
    text = json.dumps(value, separators=(",", ":"))
    assert line["length"] == len(text)
    assert line["sha256"] == hashlib.sha256(text.encode()).hexdigest()
    assert parsed(run_config=value)["truncated"] == ["run_config"]


def test_a_value_just_within_the_overflow_limit_is_kept() -> None:
    value = "z" * (
        MAX_OVERFLOW - 2
    )  # the two quotes of the JSON text bring it to the limit
    lines = overflow(run_config=value, max_run_config=100)

    assert lines[0]["parts"] > 0
    assert rebuild(lines, "run_config") == value


EMOJI = "\U0001f600"
SHRINKABLE = [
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
    "error_message",
    "detail",
    "run_config",
    "reason",
]


def nastiest(**changes: object) -> AuditEvent:
    """Every field at its limit, written as emoji (twelve characters each once escaped)."""
    fields_at_limit: dict[str, object] = {name: EMOJI * 1000 for name in SHRINKABLE}
    fields_at_limit["request_id"] = EMOJI * MAX_STRING
    fields_at_limit["targets"] = tuple(EMOJI * 300 for _ in range(MAX_TARGETS + 20))
    return event(**(fields_at_limit | changes))


def test_the_limit_of_a_line_is_below_what_a_runtime_splits_at() -> None:
    assert MAX_LINE < 16 * 1024


def test_a_line_with_every_field_at_its_limit_as_emoji_stays_under_the_limit() -> None:
    line = nastiest().to_line()

    assert len(line) <= MAX_LINE


def test_no_line_of_the_nastiest_event_is_longer_than_the_limit_of_a_runtime() -> None:
    lines = nastiest().to_lines()

    assert max(len(x) for x in lines) < 16 * 1024


def test_an_ascii_line_with_every_field_at_its_limit_stays_under_the_limit() -> None:
    fields_at_limit: dict[str, object] = {name: "a" * 1000 for name in SHRINKABLE}
    fields_at_limit["targets"] = tuple("t" * 300 for _ in range(MAX_TARGETS + 20))

    assert len(event(**fields_at_limit).to_line()) <= MAX_LINE


def test_everything_that_was_moved_can_be_rebuilt_from_the_overflow_lines() -> None:
    nasty = nastiest()
    lines = [json.loads(x) for x in nasty.overflow_lines()]
    record = json.loads(nasty.to_line())

    assert record["truncated"], "the nastiest event must have cut something"
    for name in record["truncated"]:
        # Written from what nastiest() was given, not read back from the event: a value
        # taken from the code under test could not tell that the code lost something.
        expected = (
            [EMOJI * 300] * (MAX_TARGETS + 20) if name == "targets" else EMOJI * 1000
        )
        assert rebuild(lines, name) == expected, name


def test_every_cut_field_is_named_in_truncated_and_none_is_named_without_a_cut() -> (
    None
):
    nasty = nastiest()
    record = json.loads(nasty.to_line())
    overflowing = {json.loads(x)["field"] for x in nasty.overflow_lines()}

    assert set(record["truncated"]) == overflowing


def test_the_line_keeps_the_start_of_a_field_that_was_moved() -> None:
    record = json.loads(nastiest().to_line())

    for name in record["truncated"]:
        if name in ("targets", "request_id"):
            continue
        assert record[name], name
        assert (EMOJI * 1000).startswith(record[name]), name


def test_targets_that_were_moved_keep_their_first_entries() -> None:
    record = json.loads(
        nastiest(targets=tuple(f"run:{i}" + "z" * 5000 for i in range(5))).to_line()
    )

    if "targets" in record["truncated"]:
        assert record["targets"][0].startswith("run:0z")


def test_the_largest_field_is_moved_first_and_the_others_stay_whole() -> None:
    record = json.loads(
        event(email="e" * 200, run_config="c" * 13000).to_line(max_run_config=20000)
    )

    assert record["truncated"] == ["run_config"]
    assert record["email"] == "e" * 200
    assert len(record["run_config"]) < 100


def test_a_line_within_the_limit_is_left_alone() -> None:
    record = json.loads(event(email="e" * 200, run_config="c" * 6000).to_line())

    assert record["truncated"] == []
    assert record["run_config"] == "c" * 6000


def test_the_request_id_is_never_shortened_to_fit_so_that_overflow_lines_still_match_it() -> (
    None
):
    nasty = nastiest()
    record = json.loads(nasty.to_line())
    lines = [json.loads(x) for x in nasty.overflow_lines()]

    assert (
        "request_id" not in record["truncated"]
        or record["request_id"] == EMOJI * MAX_STRING
    )
    assert {p["request_id"] for p in lines} == {record["request_id"]}


def test_an_event_that_needs_no_shrinking_gives_the_same_line_as_before() -> None:
    small = event(
        sub="u", email="a@example.com", operation="terminateRun", targets=("run:abc",)
    )

    assert json.loads(small.to_line())["truncated"] == []
    assert small.overflow_lines() == []
