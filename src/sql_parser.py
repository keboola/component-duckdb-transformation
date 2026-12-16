"""
SQL parsing utilities for dependency analysis and query processing.
"""

import functools
import logging
from enum import StrEnum

import sqlglot
from sqlglot import exp
from sqlglot.tokens import TokenType

from configuration import Block, Code


class StatementType(StrEnum):
    CREATE = "create"
    INSERT = "insert"
    OTHER = "other"


# Statements that change session or catalog state without reading or writing a
# table, so dependency analysis gives them no edges (e.g. INSTALL httpfs / LOAD httpfs).
# sqlglot parses LOAD, RESET, CALL and most CREATE SECRET forms as exp.Command.
SESSION_STATEMENTS = (
    exp.Install,
    exp.Command,
    exp.Set,
    exp.Pragma,
    exp.Use,
    exp.Attach,
    exp.Detach,
    exp.Transaction,
    exp.Commit,
    exp.Rollback,
)
TABLE_KINDS = {"TABLE", "VIEW"}


_DUCKDB_DIALECT = sqlglot.Dialect.get_or_raise("duckdb")


@functools.lru_cache(maxsize=1024)
def _parse_duckdb(sql: str) -> tuple[exp.Expression | None, ...]:
    """Parse once per statement; each SQLParser method reads the same AST."""
    return tuple(sqlglot.parse(sql, read="duckdb"))


def _has_session_statement_token(sql: str) -> bool:
    """Token-based fallback when sqlglot cannot parse a statement (e.g. PIVOT inside SET VARIABLE)."""
    try:
        tokens = _DUCKDB_DIALECT.tokenize(sql)
    except Exception:
        return False
    at_statement_start = True
    for token in tokens:
        if token.token_type == TokenType.SEMICOLON:
            at_statement_start = True
            continue
        if at_statement_start:
            if token.text.upper() in ("SET", "RESET"):
                return True
            at_statement_start = False
    return False


class SQLParser:
    """Utility class for parsing SQL and extracting dependencies and outputs."""

    def __init__(self):
        self.logger = logging.getLogger(self.__class__.__name__)

    def classify_statement(self, sql: str) -> StatementType:
        """
        Classify a SQL statement by its top-level type.

        Uses AST inspection rather than substring matching so that identifiers
        like ``createdate`` inside an INSERT body don't get the statement
        misclassified as a CREATE.
        """
        try:
            parsed = _parse_duckdb(sql)
        except Exception as e:
            self.logger.warning(f"Failed to parse SQL for classification: {e}")
            return StatementType.OTHER
        for statement in parsed:
            if statement is None:
                continue
            if isinstance(statement, exp.Insert):
                return StatementType.INSERT
            if isinstance(statement, exp.Create):
                return StatementType.CREATE
        return StatementType.OTHER

    def is_order_barrier(self, sql: str) -> bool:
        """
        True when the statement must run in script order within its code: it changes
        session or catalog state (extensions, settings, attached databases, secrets,
        macros, schemas), or it cannot be parsed, so its dependencies are unknown.
        """
        try:
            parsed = _parse_duckdb(sql)
        except Exception as e:
            self.logger.debug(f"Unparseable statement is ordered as a barrier: {e}")
            return True
        for statement in parsed:
            if isinstance(statement, SESSION_STATEMENTS):
                return True
            is_catalog_change = isinstance(statement, (exp.Create, exp.Drop))
            if is_catalog_change and str(statement.args.get("kind")).upper() not in TABLE_KINDS:
                return True
        return False

    def is_session_statement(self, sql: str) -> bool:
        """
        True for `SET`, `SET VARIABLE` and `RESET`: they change connection-scoped state that
        later statements rely on but never reference as a table.
        """
        try:
            parsed = _parse_duckdb(sql)
        except Exception as e:
            self.logger.debug(f"Falling back to token check for unparseable statement: {e}")
            return _has_session_statement_token(sql)
        return any(
            isinstance(statement, exp.Set)
            or (isinstance(statement, exp.Command) and str(statement.this).upper() == "RESET")
            for statement in parsed
            if statement is not None
        )

    def extract_dependencies_and_outputs(self, sql: str) -> tuple[set[str], set[str]]:
        """
        Extract table dependencies and outputs from SQL query.

        Args:
            sql: SQL query string

        Returns:
            Tuple of (dependencies, outputs) sets
        """
        try:
            parsed = _parse_duckdb(sql)
            dependencies = set()
            outputs = set()

            for statement in parsed:
                if statement is None:
                    continue

                # Find all table references (dependencies)
                # Exclude INSERT target tables from dependencies by identifying the target table
                # (see logic below: insert_target is set for INSERT statements, and such tables are skipped in the loop)
                insert_target = None
                if isinstance(statement, exp.Insert):
                    if statement.this and hasattr(statement.this, "name"):
                        insert_target = statement.this.name

                for table in statement.find_all(exp.Table):
                    table_name = table.name
                    if table_name and table_name != insert_target:
                        dependencies.add(table_name)

                # Find CREATE statements (outputs)
                if isinstance(statement, exp.Create):
                    if statement.this:
                        # For CREATE TABLE, statement.this is a Schema object
                        if hasattr(statement.this, "this") and statement.this.this:
                            outputs.add(statement.this.this.name)
                        elif hasattr(statement.this, "name") and statement.this.name:
                            outputs.add(statement.this.name)

                # Find INSERT statements (output only)
                # Note: INSERT table dependencies are handled explicitly in orchestrator
                if isinstance(statement, exp.Insert):
                    if statement.this and hasattr(statement.this, "name"):
                        table_name = statement.this.name
                        # INSERT modifies the table (output)
                        outputs.add(table_name)
                        # Exclude INSERT target table from dependencies to prevent self-dependencies
                        # (i.e., a table being both an output and a dependency in the same statement)

                # Find other statements that modify tables (UPDATE, DELETE, etc.)
                if isinstance(statement, (exp.Update, exp.Delete)):
                    if statement.this and hasattr(statement.this, "name"):
                        outputs.add(statement.this.name)

                # Remove CTEs from dependencies (they're defined in the same query)
                for cte in statement.find_all(exp.CTE):
                    if cte.alias:
                        dependencies.discard(cte.alias)

            # Remove CREATE outputs from dependencies (can't depend on what you create)
            # But keep INSERT dependencies (you need the table to exist before inserting)
            create_outputs = set()
            for statement in parsed:
                if statement is None:
                    continue
                if isinstance(statement, exp.Create):
                    if statement.this:
                        # For CREATE TABLE, statement.this is a Schema object
                        if hasattr(statement.this, "this") and statement.this.this:
                            create_outputs.add(statement.this.this.name)
                        elif hasattr(statement.this, "name") and statement.this.name:
                            create_outputs.add(statement.this.name)
            # A query cannot depend on a table it creates within the same SQL
            # string (create_outputs is collected across every statement in this
            # query, not a single statement). Compare case-insensitively (DuckDB
            # identifiers are case-insensitive) but keep the original-case names
            # for any remaining dependencies.
            create_outputs_normalized = {output.casefold() for output in create_outputs}
            dependencies = {dep for dep in dependencies if dep.casefold() not in create_outputs_normalized}

            return dependencies, outputs

        except Exception as e:
            self.logger.warning(f"Failed to parse SQL: {e}")
            return set(), set()

    @staticmethod
    def iterate_blocks(blocks: list[Block]):
        """
        Generator that yields (block, code, script, index) tuples.

        Args:
            blocks: List of blocks from configuration

        Yields:
            Tuple of (block, code, script, script_index)
        """
        for block in blocks:
            for code in block.codes:
                for i, script in enumerate(code.script):
                    yield block, code, script, i

    @staticmethod
    def get_query_name(code: Code, script_index: int) -> str:
        """
        Generate query name from code and script index.

        Args:
            code: Code object
            script_index: Index of script in code.script list

        Returns:
            Query name string
        """
        if len(code.script) > 1:
            return f"{code.name}_{script_index}"
        return code.name
