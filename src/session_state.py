"""Session state (variables and settings) shared across DuckDB cursors."""

import logging
from dataclasses import dataclass, field

from duckdb import DuckDBPyConnection, InvalidInputException
from keboola.component.exceptions import UserException

# Only LOCAL settings can differ per connection; a plain SET of a GLOBAL setting is already shared.
SETTINGS_QUERY = "SELECT name, value FROM duckdb_settings() WHERE scope = 'LOCAL'"
VARIABLES_QUERY = "SELECT name, type FROM duckdb_variables() ORDER BY name"
# Settings that stay local to the statement and are not propagated to subsequent cursors:
# - schema / search_path: Keboola output mapping exports unqualified table names from the default schema.
# - profiling settings: stay local to the statement (same as before session-state propagation) so internal
#   capture and export queries never overwrite a user's query profile.
EXCLUDED_SETTINGS = frozenset(
    {
        "schema",
        "search_path",
        "custom_profiling_settings",
        "enable_profiling",
        "profile_output",
        "profiling_coverage",
        "profiling_mode",
        "profiling_output",
        "profiling_renderer_settings",
    }
)


def _quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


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

    def apply(self, cursor: DuckDBPyConnection) -> None:
        """Apply settings first, so values that depend on them (e.g. TIMESTAMPTZ and TimeZone) are cast correctly."""
        for name, value in self.settings.items():
            cursor.execute(f"SET SESSION {_quote_identifier(name)} = ?", [value])
        for variable in self.variables:
            cursor.execute(
                f"SET VARIABLE {_quote_identifier(variable.name)} = CAST(? AS {variable.type})",
                [variable.value],
            )

    @staticmethod
    def capture(cursor: DuckDBPyConnection, connection: DuckDBPyConnection) -> "SessionState":
        """Capture the variables of `cursor` and its settings that differ from a fresh cursor of `connection`."""
        # Suppress profile output on this cursor before running any introspection queries so a profile
        # written by the user's statement is never overwritten (works across DuckDB 1.4.4, 1.5.2, and 2.0.0).
        # PRAGMA disable_profiling also succeeds when lock_configuration = true on DuckDB 1.4.4/1.5.2; on 2.0.0
        # locked configuration rejects it with InvalidInputException, which we ignore so locked scripts still run.
        try:
            cursor.execute("PRAGMA disable_profiling")
        except InvalidInputException:
            pass

        current_settings = dict(cursor.execute(SETTINGS_QUERY).fetchall())
        fresh_cursor = connection.cursor()
        try:
            default_settings = dict(fresh_cursor.execute(SETTINGS_QUERY).fetchall())
        finally:
            fresh_cursor.close()
        settings = {
            name: value
            for name, value in current_settings.items()
            if value is not None and name.lower() not in EXCLUDED_SETTINGS and value != default_settings.get(name)
        }

        variables = []
        for name, variable_type in cursor.execute(VARIABLES_QUERY).fetchall():
            [(value,)] = cursor.execute(f"SELECT getvariable({_quote_literal(name)})::VARCHAR").fetchall()
            try:
                [(round_trips,)] = cursor.execute(
                    f"SELECT CAST(? AS {variable_type}) IS NOT DISTINCT FROM getvariable({_quote_literal(name)})",
                    [value],
                ).fetchall()
            except Exception as e:
                raise UserException(
                    f"Variable '{name}' of type {variable_type} cannot be passed to the following queries. "
                    "Use a supported type (e.g. VARCHAR, numbers, dates, lists, structs) or a one-row table."
                ) from e
            if not round_trips:
                raise UserException(
                    f"Variable '{name}' of type {variable_type} cannot be passed to the following queries. "
                    "Use a supported type (e.g. VARCHAR, numbers, dates, lists, structs) or a one-row table."
                )
            variables.append(Variable(name=name, type=variable_type, value=value))

        state = SessionState(settings=settings, variables=tuple(variables))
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
