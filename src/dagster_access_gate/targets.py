import json
from dataclasses import dataclass
from typing import Any, Final

from graphql import (
    BooleanValueNode,
    EnumValueNode,
    FloatValueNode,
    IntValueNode,
    ListValueNode,
    NullValueNode,
    ObjectValueNode,
    StringValueNode,
    ValueNode,
    VariableNode,
)

from dagster_access_gate.analysis import RootField
from dagster_access_gate.mutations import RunConfigSpec, TargetSpec, lookup

PART_SEPARATOR: Final = "/"
ELEMENT: Final = "."
JOINED: Final = "[]"
ROOT: Final = "$"
# A guard, not a limit of the record (that cuts, and keeps the rest in overflow lines):
# a list in a request can be as long as the body is.
MAX_EXTRACTED: Final = 10_000


@dataclass(frozen=True)
class Extracted:
    targets: tuple[str, ...] = ()
    detail: str | None = None
    run_config: str | None = None


def extract(field: RootField, variables: object) -> Extracted:
    """What a mutation acted on, read from the keys that mutations.json lists, and nothing else.

    The whole `variables` is never taken: the table names the argument and the key of
    each target, in the query or in the variables, and only those are read.
    """
    entry = lookup(field.name)
    if not entry.targets and not entry.detail and not entry.run_config:
        return Extracted()
    wanted = _top_level_names(entry.targets, entry.detail, entry.run_config)
    root = _arguments(field, variables, wanted)
    targets: list[str] = []
    for spec in entry.targets:
        targets.extend(_apply(spec, root))
        if len(targets) >= MAX_EXTRACTED:
            targets = targets[:MAX_EXTRACTED]
            break
    changes = [
        f"{path.rsplit('.', 1)[-1]}={text}"
        for path in entry.detail
        if (text := _change(_get(root, path))) is not None
    ]
    return Extracted(
        tuple(targets), ",".join(changes) or None, _run_config(entry.run_config, root)
    )


def _top_level_names(
    specs: tuple[TargetSpec, ...],
    detail: tuple[str, ...],
    run_config: RunConfigSpec | None,
) -> set[str]:
    paths = list(detail)
    if run_config:
        paths.append(run_config.each or run_config.path)
    for spec in specs:
        base = [spec.each] if spec.each else []
        paths.extend(base)
        for alternatives in spec.parts:
            # A path inside `each` belongs to the element, unless it starts with `$`.
            paths.extend(p for p in alternatives if p.startswith(ROOT) or not spec.each)
    return {
        p.removeprefix(ROOT).split(".")[0]
        for p in paths
        if p.removeprefix(ROOT) not in ("", ELEMENT)
    }


def _arguments(field: RootField, variables: object, wanted: set[str]) -> dict[str, Any]:
    given: dict[str, Any] = variables if isinstance(variables, dict) else {}
    defaults = dict(field.defaults)
    return {
        name: _value(node, given, defaults)
        for name, node in field.arguments
        if name in wanted
    }


def _value(
    node: ValueNode, given: dict[str, Any], defaults: dict[str, ValueNode]
) -> Any:
    if isinstance(node, VariableNode):
        name = node.name.value
        if name in given:
            return given[name]
        return _value(defaults[name], {}, {}) if name in defaults else None
    if isinstance(node, StringValueNode | EnumValueNode):
        return node.value
    if isinstance(node, BooleanValueNode):
        return node.value
    if isinstance(node, IntValueNode):
        return int(node.value)
    if isinstance(node, FloatValueNode):
        return float(node.value)
    if isinstance(node, NullValueNode):
        return None
    if isinstance(node, ListValueNode):
        return [_value(v, given, defaults) for v in node.values]
    if isinstance(node, ObjectValueNode):
        return {f.name.value: _value(f.value, given, defaults) for f in node.fields}
    return None


def _get(source: Any, path: str) -> Any:
    if path in ("", ELEMENT):
        return source
    for name in path.split("."):
        if not isinstance(source, dict):
            return None
        source = source.get(name)
    return source


def _text(value: Any) -> str | None:
    """A non-empty string; anything else is no value."""
    return value if isinstance(value, str) and value else None


def _joined(value: Any) -> str | None:
    """A list of strings (an asset key) joined; a single string is a list of one, as GraphQL reads it."""
    values = _as_list(value)
    if values and all(isinstance(v, str) and v for v in values):
        return PART_SEPARATOR.join(values)
    return None


def _as_list(value: Any) -> list[Any]:
    # GraphQL reads a single value where a list is expected as a list of one, in the
    # query and in the variables: leaving it out would record less than was done.
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def _change(value: Any) -> str | None:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return str(value)
    return value if isinstance(value, str) and value else None


def _apply(spec: TargetSpec, root: dict[str, Any]) -> list[str]:
    elements = [root] if spec.each is None else _as_list(_get(root, spec.each))
    found: list[str] = []
    for element in elements:
        parts: list[str] = []
        for alternatives in spec.parts:
            text = next(
                (t for p in alternatives if (t := _part(p, root, element)) is not None),
                None,
            )
            if text is None:
                break
            parts.append(text)
        else:
            found.append(f"{spec.kind.value}:{PART_SEPARATOR.join(parts)}")
        if len(found) >= MAX_EXTRACTED:
            break
    return found


def _part(path: str, root: dict[str, Any], element: Any) -> str | None:
    joined = path.endswith(JOINED)
    path = path.removesuffix(JOINED)
    value = (
        _get(root, path.removeprefix(ROOT))
        if path.startswith(ROOT)
        else _get(element, path)
    )
    return _joined(value) if joined else _text(value)


def _run_config(spec: RunConfigSpec | None, root: dict[str, Any]) -> str | None:
    """The run config of a launch, as text: a string as it was sent, an object as JSON.

    For several launches, a JSON array with one entry for each, `null` for one with no
    config, so that it lines up with the jobs in the targets.
    """
    if spec is None:
        return None
    if spec.each is None:
        return _config_text(_get(root, spec.path))
    configs = [
        _config_value(_get(e, spec.path))
        for e in _as_list(_get(root, spec.each))[:MAX_EXTRACTED]
    ]
    if all(c is None for c in configs):
        return None
    return json.dumps(configs, ensure_ascii=False, separators=(",", ":"))


def _config_value(value: Any) -> Any:
    if isinstance(value, str):
        return value or None
    return value if isinstance(value, dict | list) else None


def _config_text(value: Any) -> str | None:
    config = _config_value(value)
    if config is None or isinstance(config, str):
        return config
    return json.dumps(config, ensure_ascii=False, separators=(",", ":"))
