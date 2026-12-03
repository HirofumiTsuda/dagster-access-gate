from dataclasses import dataclass, field
from functools import lru_cache
from typing import Final

from graphql import (
    DocumentNode,
    FieldNode,
    FragmentDefinitionNode,
    FragmentSpreadNode,
    GraphQLError,
    InlineFragmentNode,
    OperationDefinitionNode,
    OperationType,
    SelectionSetNode,
    ValueNode,
    parse,
)

from dagster_access_gate.reading import Reason, Unreadable

PARSE_CACHE_SIZE: Final = 1024
INTROSPECTION_PREFIX: Final = "__"
# graphql-core stops a document nested too deeply with a syntax error of its own
# (no exception type to tell it by), and so does the Dagster webserver that runs it.
# The range of graphql-core is pinned, and a test fails if this text changes.
NESTED_TOO_DEEPLY: Final = "nested too deeply"


@dataclass(frozen=True)
class RootField:
    name: str
    alias: str | None = None
    # What the field was given, as the parse has it (a value is a literal or a variable),
    # and the defaults of the variables of its operation. Kept for reading the targets
    # (`targets.py`); they are not part of what makes two fields equal.
    arguments: tuple[tuple[str, ValueNode], ...] = field(
        default=(), compare=False, repr=False
    )
    defaults: tuple[tuple[str, ValueNode], ...] = field(
        default=(), compare=False, repr=False
    )

    @property
    def response_key(self) -> str:
        """The key of this field in the response: the alias, or else the name."""
        return self.alias or self.name


@dataclass(frozen=True)
class Analysis:
    mutations: tuple[RootField, ...]


class _UndefinedFragmentError(Exception):
    pass


class _FragmentCycleError(Exception):
    pass


@lru_cache(maxsize=PARSE_CACHE_SIZE)
def _parse(query: str) -> DocumentNode | Reason:
    # Cached by the text of the query, because the UI sends the same ones again
    # and again; parsing a few KB costs milliseconds. The operation name is not
    # part of the key: choosing an operation is cheap and does not need the parse.
    try:
        return parse(query, no_location=True)
    except GraphQLError as error:
        return (
            Reason.TOO_DEEP
            if NESTED_TOO_DEEPLY in error.message
            else Reason.SYNTAX_ERROR
        )
    except RecursionError:
        return Reason.TOO_DEEP


parse_cache_info = _parse.cache_info


def analyze(query: str, operation_name: object) -> Analysis | Unreadable:
    parsed = _parse(query)
    if isinstance(parsed, Reason):
        return Unreadable(parsed)

    operations = [
        d for d in parsed.definitions if isinstance(d, OperationDefinitionNode)
    ]
    fragments: dict[str, list[FragmentDefinitionNode]] = {}
    for definition in parsed.definitions:
        if isinstance(definition, FragmentDefinitionNode):
            fragments.setdefault(definition.name.value, []).append(definition)

    selected = _select(operations, operation_name)
    if selected is None:
        return Unreadable(Reason.UNKNOWN_OPERATION)

    found: list[RootField] = []
    try:
        for operation in selected:
            if operation.operation is OperationType.MUTATION:
                defaults = tuple(
                    (v.variable.name.value, v.default_value)
                    for v in operation.variable_definitions or ()
                    if v.default_value is not None
                )
                found.extend(
                    _root_fields(operation.selection_set, fragments, (), defaults)
                )
    except _UndefinedFragmentError:
        return Unreadable(Reason.UNDEFINED_FRAGMENT)
    except _FragmentCycleError:
        return Unreadable(Reason.FRAGMENT_CYCLE)
    except RecursionError:
        return Unreadable(Reason.TOO_DEEP)
    return Analysis(tuple(found))


def _select(
    operations: list[OperationDefinitionNode], operation_name: object
) -> list[OperationDefinitionNode] | None:
    if operation_name is None:
        # The server runs one operation, and an error if there are several and no
        # name. The gate counts all of them: it may say too much, never too little.
        return operations
    if not isinstance(operation_name, str):
        return None
    chosen = [
        o for o in operations if o.name is not None and o.name.value == operation_name
    ]
    return chosen or None


def _root_fields(
    selection_set: SelectionSetNode,
    fragments: dict[str, list[FragmentDefinitionNode]],
    path: tuple[str, ...],
    defaults: tuple[tuple[str, ValueNode], ...],
) -> list[RootField]:
    # @skip and @include are not evaluated, for the same reason as above.
    found: list[RootField] = []
    for selection in selection_set.selections:
        if isinstance(selection, FieldNode):
            name = selection.name.value
            if not name.startswith(INTROSPECTION_PREFIX):
                found.append(
                    RootField(
                        name,
                        selection.alias.value if selection.alias else None,
                        tuple(
                            (a.name.value, a.value) for a in selection.arguments or ()
                        ),
                        defaults,
                    )
                )
        elif isinstance(selection, InlineFragmentNode):
            found.extend(
                _root_fields(selection.selection_set, fragments, path, defaults)
            )
        elif isinstance(selection, FragmentSpreadNode):
            name = selection.name.value
            if name not in fragments:
                raise _UndefinedFragmentError(name)
            if name in path:
                raise _FragmentCycleError(name)
            for fragment in fragments[name]:
                found.extend(
                    _root_fields(
                        fragment.selection_set, fragments, (*path, name), defaults
                    )
                )
    return found
