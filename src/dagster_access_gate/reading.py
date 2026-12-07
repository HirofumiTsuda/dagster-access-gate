import json
from dataclasses import dataclass
from enum import StrEnum
from http import HTTPMethod
from typing import Any, Final

from starlette.requests import Request

ACCEPT: Final = "Accept"
CONTENT_TYPE: Final = "Content-Type"

HTML: Final = "text/html"
JSON: Final = "application/json"
GRAPHQL: Final = "application/graphql"

QUERY: Final = "query"
VARIABLES: Final = "variables"
OPERATION_NAME: Final = "operationName"


class Reason(StrEnum):
    GRAPHIQL_PAGE = "graphiql_page"
    METHOD_NOT_ALLOWED = "method_not_allowed"
    INVALID_JSON = "invalid_json"
    BODY_NOT_UTF8 = "body_not_utf8"
    BODY_NOT_AN_OBJECT = "body_not_an_object"
    NO_QUERY = "no_query"
    QUERY_NOT_A_STRING = "query_not_a_string"
    MALFORMED_VARIABLES = "malformed_variables"
    SYNTAX_ERROR = "syntax_error"
    UNDEFINED_FRAGMENT = "undefined_fragment"
    FRAGMENT_CYCLE = "fragment_cycle"
    UNKNOWN_OPERATION = "unknown_operation"
    TOO_DEEP = "too_deep"
    NON_ASCII_TARGET = "non_ascii_target"
    INTERNAL_ERROR = "internal_error"
    BODY_TOO_LARGE = "body_too_large"
    BODY_TIMEOUT = "body_timeout"
    SIMPLE_REQUEST = "simple_request"


@dataclass(frozen=True)
class Read:
    query: str
    variables: Any
    operation_name: Any


@dataclass(frozen=True)
class Unreadable:
    reason: Reason


async def read_request(request: Request) -> Read | Unreadable:
    # The same conditions, in the same order, as Dagster's graphql_http_endpoint,
    # on the same Starlette classes. A reader of our own (a stricter content-type
    # check, a different query-string parser) would disagree with the server on
    # some request, and that request is where an audit record gets a hole.
    # tests/test_reading_matches_dagster.py runs Dagster's code on the same corpus.
    data: Any
    if request.method == HTTPMethod.GET:
        if HTML in request.headers.get(ACCEPT, ""):
            return Unreadable(Reason.GRAPHIQL_PAGE)
        data = request.query_params
    elif request.method == HTTPMethod.POST:
        content_type = request.headers.get(CONTENT_TYPE, "")
        if JSON in content_type:
            try:
                data = await request.json()
            except json.JSONDecodeError:
                return Unreadable(Reason.INVALID_JSON)
            except UnicodeDecodeError:
                return Unreadable(Reason.BODY_NOT_UTF8)
            if not isinstance(data, dict):
                return Unreadable(Reason.BODY_NOT_AN_OBJECT)
        elif GRAPHQL in content_type:
            try:
                data = {QUERY: (await request.body()).decode()}
            except UnicodeDecodeError:
                return Unreadable(Reason.BODY_NOT_UTF8)
        else:
            data = request.query_params
    else:
        return Unreadable(Reason.METHOD_NOT_ALLOWED)

    query = data.get(QUERY)
    variables = data.get(VARIABLES)
    operation_name = data.get(OPERATION_NAME)

    if query is None:
        return Unreadable(Reason.NO_QUERY)
    if not isinstance(query, str):
        return Unreadable(Reason.QUERY_NOT_A_STRING)

    if isinstance(variables, str):
        try:
            variables = json.loads(variables)
        except json.JSONDecodeError:
            return Unreadable(Reason.MALFORMED_VARIABLES)

    return Read(query, variables, operation_name)
