"""Session state (variables and settings) shared across DuckDB cursors."""

import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import unquote, urlparse

from duckdb import DuckDBPyConnection
from keboola.component.exceptions import UserException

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
    }
)


_PROFILE_FORMATS = ("json", "query_tree", "query_tree_optimizer")


def _snapshot_cursor_profiles(cursor: DuckDBPyConnection) -> dict[str, str]:
    """Read the last user query's profile from `cursor` in memory before capture queries overwrite it."""
    try:
        json_profile = cursor.get_profiling_information("json")
        parsed = json.loads(json_profile)
    except Exception:
        return {}
    if isinstance(parsed, dict) and set(parsed) == {"result"}:
        return {}
    profiles = {"json": json_profile}
    for fmt in _PROFILE_FORMATS[1:]:
        try:
            profiles[fmt] = cursor.get_profiling_information(fmt)
        except Exception:
            pass
    return profiles


def _resolve_local_profile_path(output_path: str) -> Path | None:
    """Resolve DuckDB local filesystem paths (`file:` URIs and `~` expansion); return None for remote URIs."""
    parsed = urlparse(output_path)
    if parsed.scheme == "file":
        if parsed.netloc not in ("", "localhost"):
            return None
        return Path(unquote(parsed.path)).expanduser()
    if parsed.scheme and len(parsed.scheme) > 1:
        # Remote URI (e.g. s3://, https://) — not a local file path.
        return None
    return Path(output_path).expanduser()


def _restore_profile_output(
    output_path: str,
    fmt: str,
    pre_capture_profiles: dict[str, str],
    prev_resolved_path: Path | None,
    prev_file_bytes: bytes | None,
) -> None:
    resolved_path = _resolve_local_profile_path(output_path)
    if resolved_path is None:
        return
    try:
        if fmt in pre_capture_profiles:
            resolved_path.write_text(pre_capture_profiles[fmt], encoding="utf-8")
        elif prev_file_bytes is not None and resolved_path == prev_resolved_path:
            resolved_path.write_bytes(prev_file_bytes)
    except OSError as e:
        logging.warning(f"Failed to restore DuckDB query profile at '{output_path}': {e}")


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

    def apply(self, cursor: DuckDBPyConnection, exclude_settings: frozenset[str] = frozenset()) -> None:
        """Apply settings first, so values that depend on them (e.g. TIMESTAMPTZ and TimeZone) are cast correctly."""
        for name, value in self.settings.items():
            if name.lower() in exclude_settings:
                continue
            cursor.execute(f"SET SESSION {_quote_identifier(name)} = ?", [value])
        for variable in self.variables:
            cursor.execute(
                f"SET VARIABLE {_quote_identifier(variable.name)} = CAST(? AS {variable.type})",
                [variable.value],
            )

    @staticmethod
    def capture(
        cursor: DuckDBPyConnection,
        connection: DuckDBPyConnection,
        previous_state: "SessionState | None" = None,
    ) -> "SessionState":
        """Capture the variables of `cursor` and its settings that differ from a fresh cursor of `connection`."""
        pre_capture_profiles = _snapshot_cursor_profiles(cursor)
        prev_resolved_path = None
        prev_file_bytes = None
        if previous_state is not None:
            prev_output_path = previous_state.settings.get("profiling_output") or previous_state.settings.get(
                "profile_output"
            )
            if prev_output_path:
                prev_resolved_path = _resolve_local_profile_path(prev_output_path)
                if prev_resolved_path is not None and prev_resolved_path.is_file():
                    try:
                        prev_file_bytes = prev_resolved_path.read_bytes()
                    except OSError:
                        prev_file_bytes = None

        current_settings = dict(cursor.execute(SETTINGS_QUERY).fetchall())
        # Disable profiling on this cursor before running the remaining introspection queries
        # so they do not emit additional profiles.
        if current_settings.get("enable_profiling"):
            cursor.execute("PRAGMA disable_profiling")

        try:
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
        finally:
            fmt = current_settings.get("enable_profiling")
            output_path = current_settings.get("profiling_output") or current_settings.get("profile_output")
            if fmt and fmt != "no_output" and output_path:
                _restore_profile_output(output_path, fmt, pre_capture_profiles, prev_resolved_path, prev_file_bytes)
