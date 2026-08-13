"""Tests for the dashboard's pure helpers (GAPS.md F3, F5).

streamlit_app.py is a script, not an importable module: importing it executes
the whole dashboard (st.set_page_config, sidebar queries, a Snowflake
connection). So instead of importing, these tests parse the file and extract
just the self-contained helper functions. That keeps them runnable in CI with
neither streamlit nor Snowflake installed, and still guards the two functions
whose failure modes took the whole page down.
"""
from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest

APP = Path(__file__).resolve().parent.parent / "streamlit_app.py"
# Helpers that depend on nothing but the stdlib and can be lifted out safely.
EXTRACTABLE = {"_as_list", "_is_connection_error"}


@pytest.fixture(scope="module")
def helpers() -> dict:
    tree = ast.parse(APP.read_text(encoding="utf-8"))
    namespace: dict = {"json": json}
    found = {}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in EXTRACTABLE:
            exec(compile(ast.Module([node], []), str(APP), "exec"), namespace)
            found[node.name] = namespace[node.name]
    missing = EXTRACTABLE - set(found)
    assert not missing, f"helpers vanished from streamlit_app.py: {missing}"
    return found


class TestAsList:
    """GAPS.md F5: a str positive_themes used to trigger json.loads on *both*
    columns, so a null negative_themes raised TypeError outside safe_query and
    killed the entire page."""

    def test_none_becomes_empty(self, helpers):
        assert helpers["_as_list"](None) == []

    def test_list_passes_through(self, helpers):
        assert helpers["_as_list"](["a", "b"]) == ["a", "b"]

    def test_json_string_is_parsed(self, helpers):
        assert helpers["_as_list"]('["a","b"]') == ["a", "b"]

    def test_non_json_string_is_wrapped(self, helpers):
        assert helpers["_as_list"]("not json at all") == ["not json at all"]

    def test_json_scalar_is_wrapped(self, helpers):
        assert helpers["_as_list"]('"single"') == ["single"]

    def test_columns_are_independent(self, helpers):
        """The exact F5 crash shape: parseable str + null, together."""
        as_list = helpers["_as_list"]
        assert as_list('["x"]') == ["x"]
        assert as_list(None) == []

    def test_unexpected_scalar_does_not_raise(self, helpers):
        assert helpers["_as_list"](42) == [42]


class TestIsConnectionError:
    """GAPS.md F3: only genuine dead-connection errors should trigger the
    reconnect-and-retry path; a real SQL error must propagate."""

    @pytest.mark.parametrize(
        "message",
        [
            "Connection is closed",
            "Authentication token has expired",
            "session no longer exists",
            "Connection already closed",
        ],
    )
    def test_detects_dead_connection(self, helpers, message):
        assert helpers["_is_connection_error"](Exception(message)) is True

    @pytest.mark.parametrize(
        "message",
        [
            "SQL compilation error: object 'REVIEWS_RAW' does not exist",
            "Numeric value 'abc' is not recognized",
            "insufficient privileges to operate on table",
        ],
    )
    def test_ignores_real_query_errors(self, helpers, message):
        assert helpers["_is_connection_error"](Exception(message)) is False

    def test_is_case_insensitive(self, helpers):
        assert helpers["_is_connection_error"](Exception("CONNECTION IS CLOSED")) is True
