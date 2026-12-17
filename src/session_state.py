"""Session state (variables and settings) shared across DuckDB cursors."""

import logging
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

import sqlglot
from duckdb import DuckDBPyConnection
from keboola.component.exceptions import UserException
from sqlglot import TokenType, exp

# Only LOCAL settings can differ per connection; a plain SET of a GLOBAL setting is already shared.
SETTINGS_QUERY = "SELECT name, value FROM duckdb_settings() WHERE scope = 'LOCAL'"
VARIABLES_QUERY = "SELECT name, type FROM duckdb_variables() ORDER BY name"
# Schema/search_path changes are not propagated: Keboola output mapping exports unqualified
# table names from the default schema, so carrying them over breaks existing configs using SET schema.
EXCLUDED_SETTINGS = frozenset({"schema", "search_path"})
# Profiling settings are omitted when exporting output tables so internal DESCRIBE/COPY
# statements do not overwrite a query profile saved by the transformation.
PROFILING_SETTINGS = frozenset(
    {
        "custom_profiling_settings",
        "enable_profiling",
        "profile_output",
        "profiling_coverage",
        "profiling_mode",
        "profiling_output",
        "profiling_renderer_settings",
    }
)
_ENABLE_PROFILING_SETTINGS = frozenset({"enable_profiling", "profiling_mode"})
_ENABLE_PROFILING_PRAGMAS = frozenset({"enable_profiling", "disable_profiling", "profiling_mode"})
_SET_SCOPES = frozenset({"session", "local", "global"})


def _quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _is_enable_profiling_control(stmt_sql: str) -> bool:
    """Return True only when `stmt_sql` directly targets a profiling control setting/pragma (never SET/RESET VARIABLE)."""
    try:
        tokens = sqlglot.tokenize(stmt_sql, read="duckdb")
    except sqlglot.errors.TokenError:
        return False
    if len(tokens) < 2:
        return False

    first = tokens[0].text.lower()
    if first in ("set", "reset"):
        rest = tokens[1:]
        if first == "reset" and len(rest) == 1:
            # SQLGlot tokenizes RESET as a command and bundles its payload into one raw token;
            # re-tokenize the payload so scopes, comments, and identifiers are parsed individually.
            try:
                rest = sqlglot.tokenize(rest[0].text, read="duckdb")
            except sqlglot.errors.TokenError:
                return False
        if not rest:
            return False
        idx = 0
        second = rest[idx].text.lower()
        if second == "variable":
            return False
        if second in _SET_SCOPES:
            idx += 1
            if idx >= len(rest):
                return False
        target = rest[idx].text.strip('"').lower()
        return target in _ENABLE_PROFILING_SETTINGS
    if first == "pragma":
        target = tokens[1].text.strip('"').lower()
        return target in _ENABLE_PROFILING_PRAGMAS
    return False


def _extract_enable_profiling_statements(query_sql: str) -> list[str]:
    """Return statements in `query_sql` that directly change `enable_profiling`."""
    try:
        statements = sqlglot.parse(query_sql, read="duckdb")
    except sqlglot.errors.ParseError:
        return _extract_enable_profiling_statements_from_tokens(query_sql)

    result: list[str] = []
    for stmt in statements:
        if stmt is None or not isinstance(stmt, (exp.Set, exp.Pragma, exp.Command)):
            continue
        rendered = stmt.sql(dialect="duckdb")
        if _is_enable_profiling_control(rendered):
            result.append(rendered)
    return result


def _extract_enable_profiling_statements_from_tokens(query_sql: str) -> list[str]:
    """Fallback statement extractor when SQLGlot cannot parse a statement in `query_sql`."""
    try:
        tokens = sqlglot.tokenize(query_sql, read="duckdb")
    except sqlglot.errors.TokenError:
        return []

    chunks: list[str] = []
    start = 0
    for token in tokens:
        if token.token_type == TokenType.SEMICOLON:
            chunks.append(query_sql[start : token.start])
            start = token.end + 1
    chunks.append(query_sql[start:])

    result: list[str] = []
    for chunk in chunks:
        stripped = chunk.strip()
        if stripped and _is_enable_profiling_control(stripped):
            result.append(stripped)
    return result


def _resolve_enable_profiling(
    connection: DuckDBPyConnection,
    previous_state: "SessionState | None",
    variables: tuple["Variable", ...],
    profiling_stmts: list[str],
) -> str | None:
    """
    Determine the effective `enable_profiling` value after `query_sql` ran without triggering
    profile output on the user's destination.
    """
    previous_value = previous_state.settings.get("enable_profiling") if previous_state else None
    if not profiling_stmts:
        return previous_value

    probe_cursor = connection.cursor()
    try:
        if previous_state is not None:
            previous_state.apply(probe_cursor, exclude_settings=PROFILING_SETTINGS)
        for variable in variables:
            probe_cursor.execute(
                f"SET VARIABLE {_quote_identifier(variable.name)} = CAST(? AS {variable.type})",
                [variable.value],
            )
        if previous_state is not None:
            for key in ("enable_profiling", "profiling_mode"):
                if key in previous_state.settings:
                    probe_cursor.execute(f"SET SESSION {_quote_identifier(key)} = ?", [previous_state.settings[key]])
        for stmt in profiling_stmts:
            probe_cursor.execute(stmt)
        # Direct any probe query profile into a temporary .txt file (accepted for all profiling formats
        # across DuckDB 1.4.4, 1.5.2, and 2.0.0) so it never touches user files or stdout.
        with tempfile.TemporaryDirectory() as tmpdir:
            probe_output = str(Path(tmpdir) / "probe.txt")
            probe_cursor.execute("SET SESSION profiling_output = ?", [probe_output])
            [(value,)] = probe_cursor.execute("SELECT current_setting('enable_profiling')").fetchall()
            return value
    finally:
        probe_cursor.close()


@dataclass(frozen=True)
class Variable:
    name: str
    type: str
    value: str | None  # VARCHAR rendering of the value, None for NULL


@dataclass(frozen=True)
class SessionState:
    """
    Snapshot of the session-scoped state set by `SET`, `SET VARIABLE` and `RESET` statements.

    - DuckDB keeps this state per connection, and every query runs on its own cursor (connection).
    - The snapshot is captured from the cursor that ran the session statement and applied to every new cursor.
    """

    settings: dict[str, str] = field(default_factory=dict)
    variables: tuple[Variable, ...] = ()

    @property
    def is_empty(self) -> bool:
        return not self.settings and not self.variables

    def apply(self, cursor: DuckDBPyConnection, exclude_settings: frozenset[str] = frozenset()) -> None:
        """
        Apply non-profiling settings first (so values that depend on them, e.g. TIMESTAMPTZ and TimeZone,
        are cast correctly), then variables, then profiling settings last so replaying `SET VARIABLE`
        never emits a profile over the user's profiling output.
        """
        profiling_items: list[tuple[str, str]] = []
        for name, value in self.settings.items():
            lowered = name.lower()
            if lowered in exclude_settings:
                continue
            if lowered in PROFILING_SETTINGS:
                profiling_items.append((name, value))
                continue
            cursor.execute(f"SET SESSION {_quote_identifier(name)} = ?", [value])
        for variable in self.variables:
            cursor.execute(
                f"SET VARIABLE {_quote_identifier(variable.name)} = CAST(? AS {variable.type})",
                [variable.value],
            )
        # Apply `enable_profiling` before `profiling_output` / `profile_output` so DuckDB 1.5+/2.0+
        # validates the output file extension against the active profiling format.
        profiling_items.sort(key=lambda item: (item[0].lower() != "enable_profiling", item[0].lower()))
        for name, value in profiling_items:
            cursor.execute(f"SET SESSION {_quote_identifier(name)} = ?", [value])

    @staticmethod
    def capture(
        cursor: DuckDBPyConnection,
        connection: DuckDBPyConnection,
        query_sql: str | None = None,
        previous_state: "SessionState | None" = None,
    ) -> "SessionState":
        """Capture the variables of `cursor` and its settings that differ from a fresh cursor of `connection`."""
        # If profiling may be active, switch to `no_output` BEFORE running any introspection queries.
        # `SET enable_profiling = 'no_output'` never publishes a profile and preserves every other
        # profiling setting (profiling_output, profiling_mode, etc.) across DuckDB 1.4.4, 1.5.2, and 2.0.0.
        profiling_stmts = _extract_enable_profiling_statements(query_sql) if query_sql else []
        profiling_may_be_active = bool(previous_state and previous_state.settings.get("enable_profiling")) or bool(
            profiling_stmts
        )
        if profiling_may_be_active:
            cursor.execute("SET enable_profiling = 'no_output'")

        current_settings = dict(cursor.execute(SETTINGS_QUERY).fetchall())
        fresh_cursor = connection.cursor()
        try:
            default_settings = dict(fresh_cursor.execute(SETTINGS_QUERY).fetchall())
        finally:
            fresh_cursor.close()

        variables = []
        for name, variable_type in cursor.execute(VARIABLES_QUERY).fetchall():
            [(value,)] = cursor.execute(f"SELECT getvariable({_quote_literal(name)})::VARCHAR").fetchall()
            [(round_trips,)] = cursor.execute(
                f"SELECT CAST(? AS {variable_type}) IS NOT DISTINCT FROM getvariable({_quote_literal(name)})",
                [value],
            ).fetchall()
            if not round_trips:
                raise UserException(
                    f"Variable '{name}' of type {variable_type} cannot be passed to the following queries. "
                    "Use a supported type (e.g. VARCHAR, numbers, dates, lists, structs) or a one-row table."
                )
            variables.append(Variable(name=name, type=variable_type, value=value))
        variables_tuple = tuple(variables)

        if profiling_may_be_active:
            current_settings["enable_profiling"] = _resolve_enable_profiling(
                connection, previous_state, variables_tuple, profiling_stmts
            )

        settings = {
            name: value
            for name, value in current_settings.items()
            if value is not None and name.lower() not in EXCLUDED_SETTINGS and value != default_settings.get(name)
        }

        state = SessionState(settings=settings, variables=variables_tuple)
        check_cursor = connection.cursor()
        try:
            state.apply(check_cursor)
        except Exception as e:
            raise UserException(f"Session state cannot be passed to the following queries: {e}") from e
        finally:
            check_cursor.close()
        logging.info(
            f"Session state applied to all following queries: settings {sorted(state.settings)}, "
            f"variables {[variable.name for variable in state.variables]}"
        )
        return state
