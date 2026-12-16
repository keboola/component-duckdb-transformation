import json
import shutil
import tempfile
import threading
import unittest
from collections import OrderedDict
from pathlib import Path

import duckdb
from keboola.component import CommonInterface
from keboola.component.dao import ColumnDefinition
from keboola.component.exceptions import UserException

from in_tables_creator import FileType, LocalTableCreator


class FakeTable:
    def __init__(self, schema):
        self.schema = schema


def _column(data_type: dict | None = None) -> ColumnDefinition:
    col: dict = {"name": "c"}
    if data_type is not None:
        col["data_type"] = data_type
    return ColumnDefinition().from_dict(col)


class TestGetDataTypes(unittest.TestCase):
    def setUp(self):
        self.creator = LocalTableCreator(connection=None, dtypes_infer=False)

    def test_infer_returns_none(self):
        creator = LocalTableCreator(connection=None, dtypes_infer=True)
        schema = OrderedDict(a=_column({"base": {"type": "INTEGER"}}))
        self.assertIsNone(creator._get_data_types(FakeTable(schema)))

    def test_all_base_types(self):
        schema = OrderedDict(
            a=_column({"base": {"type": "INTEGER"}}),
            b=_column({"base": {"type": "STRING"}}),
        )
        self.assertEqual(self.creator._get_data_types(FakeTable(schema)), {"a": "INTEGER", "b": "STRING"})

    def test_missing_base_column_defaults_to_varchar(self):
        # Regression: column without a "base" data type must not raise
        # "'NoneType' object has no attribute 'dtype'"; it defaults to VARCHAR.
        schema = OrderedDict(
            a=_column({"base": {"type": "INTEGER"}}),
            b=_column(),  # no data_type -> data_types == {}
            c=_column({"snowflake": {"type": "VARCHAR"}}),  # backend-only, no base
        )
        self.assertEqual(
            self.creator._get_data_types(FakeTable(schema)),
            {"a": "INTEGER", "b": "VARCHAR", "c": "VARCHAR"},
        )

    def test_non_typed_table_all_varchar(self):
        # Non-typed table (all columns without a base type) must load as VARCHAR,
        # matching how Keboola stores non-typed columns.
        schema = OrderedDict(
            a=_column(),
            b=_column({"snowflake": {"type": "VARCHAR"}}),
        )
        self.assertEqual(
            self.creator._get_data_types(FakeTable(schema)),
            {"a": "VARCHAR", "b": "VARCHAR"},
        )


if __name__ == "__main__":
    unittest.main()


class TestEmptyParquetTable(unittest.TestCase):
    """An input table with 0 rows is exported without any Parquet file (SUPPORT-18012)."""

    MANIFEST = {
        "id": "in.c-test.empty",
        "columns": ["id", "name", "qty", "price", "flag", "day", "updated", "untyped"],
        "column_metadata": {
            "id": [{"key": "KBC.datatype.basetype", "value": "INTEGER"}],
            "name": [{"key": "KBC.datatype.basetype", "value": "STRING"}],
            "qty": [
                {"key": "KBC.datatype.basetype", "value": "NUMERIC"},
                {"key": "KBC.datatype.length", "value": "38,9"},
            ],
            "price": [{"key": "KBC.datatype.basetype", "value": "FLOAT"}],
            "flag": [{"key": "KBC.datatype.basetype", "value": "BOOLEAN"}],
            "day": [{"key": "KBC.datatype.basetype", "value": "DATE"}],
            "updated": [{"key": "KBC.datatype.basetype", "value": "TIMESTAMP"}],
            "untyped": [],
        },
    }

    def _table_definition(self, manifest: dict, table_dir: str = "empty_table", as_file: bool = False):
        """Build a real TableDefinition through CommonInterface from a temporary data dir."""
        data_dir = Path(tempfile.mkdtemp())
        tables_dir = data_dir / "in" / "tables"
        tables_dir.mkdir(parents=True)
        (data_dir / "out" / "tables").mkdir(parents=True)
        if as_file:
            (tables_dir / table_dir).write_text("")  # non-sliced single file, not a folder
        else:
            (tables_dir / table_dir).mkdir()  # sliced folder with no Parquet file inside
        (tables_dir / f"{table_dir}.manifest").write_text(json.dumps(manifest))
        (data_dir / "config.json").write_text(json.dumps({"parameters": {}, "storage": {}}))
        self.addCleanup(shutil.rmtree, data_dir, True)
        return CommonInterface(data_folder_path=str(data_dir)).get_input_tables_definitions()[0]

    def test_empty_parquet_folder_creates_empty_table_from_manifest(self):
        in_table = self._table_definition(self.MANIFEST)
        connection = duckdb.connect()
        self.addCleanup(connection.close)

        result = LocalTableCreator(connection, dtypes_infer=True).create_table(
            in_table, table_name="empty_table", file_type=FileType.PARQUET
        )

        self.assertFalse(result.is_view)
        schema = {row[0]: row[1] for row in connection.execute("DESCRIBE TABLE 'empty_table'").fetchall()}
        self.assertEqual(
            schema,
            {
                "id": "BIGINT",  # INTEGER -> BIGINT, same as the cast applied to non-empty Parquet
                "name": "VARCHAR",
                "qty": "DECIMAL(38,9)",
                "price": "DOUBLE",
                "flag": "BOOLEAN",
                "day": "DATE",
                "updated": "TIMESTAMP",
                "untyped": "VARCHAR",
            },
        )
        self.assertEqual(connection.execute("SELECT count(*) FROM 'empty_table'").fetchone()[0], 0)

    def test_empty_parquet_folder_without_columns_raises_user_exception(self):
        in_table = self._table_definition({"id": "in.c-test.empty", "columns": [], "column_metadata": {}})
        connection = duckdb.connect()
        self.addCleanup(connection.close)

        with self.assertRaises(UserException):
            LocalTableCreator(connection, dtypes_infer=True).create_table(
                in_table, table_name="empty_table", file_type=FileType.PARQUET
            )

    def test_parquet_folder_with_data_is_unchanged(self):
        """Regression: the non-empty Parquet path must keep reading the files."""
        in_table = self._table_definition(self.MANIFEST, table_dir="full_table")
        writer = duckdb.connect()
        writer.execute(
            f"COPY (SELECT 1 AS id, 'a' AS name, 1.5 AS qty, 2.5 AS price, true AS flag, "
            f"DATE '2024-01-01' AS day, TIMESTAMP '2024-01-01 00:00:00' AS updated, 'x' AS untyped) "
            f"TO '{in_table.full_path}/part.parquet' (FORMAT PARQUET)"
        )
        writer.close()
        connection = duckdb.connect()
        self.addCleanup(connection.close)

        LocalTableCreator(connection, dtypes_infer=True).create_table(
            in_table, table_name="full_table", file_type=FileType.PARQUET
        )

        self.assertEqual(connection.execute("SELECT count(*) FROM 'full_table'").fetchone()[0], 1)
        schema = {row[0]: row[1] for row in connection.execute("DESCRIBE TABLE 'full_table'").fetchall()}
        self.assertEqual(schema["id"], "BIGINT")
        self.assertEqual(schema["name"], "VARCHAR")

    def test_hidden_parquet_file_is_still_read(self):
        """The existence check must use DuckDB glob semantics, which include hidden files."""
        in_table = self._table_definition(self.MANIFEST, table_dir="hidden_table")
        writer = duckdb.connect()
        writer.execute(
            f"COPY (SELECT 1 AS id, 'a' AS name, 1.5 AS qty, 2.5 AS price, true AS flag, "
            f"DATE '2024-01-01' AS day, TIMESTAMP '2024-01-01 00:00:00' AS updated, 'x' AS untyped) "
            f"TO '{in_table.full_path}/.part.parquet' (FORMAT PARQUET)"
        )
        writer.close()
        connection = duckdb.connect()
        self.addCleanup(connection.close)

        LocalTableCreator(connection, dtypes_infer=True).create_table(
            in_table, table_name="hidden_table", file_type=FileType.PARQUET
        )

        self.assertEqual(connection.execute("SELECT count(*) FROM 'hidden_table'").fetchone()[0], 1)

    def test_non_sliced_parquet_input_still_fails_loudly(self):
        """A single-file (non-sliced) Parquet input must not be turned into an empty table."""
        in_table = self._table_definition(self.MANIFEST, table_dir="single_file", as_file=True)
        connection = duckdb.connect()
        self.addCleanup(connection.close)

        with self.assertRaises(UserException):
            LocalTableCreator(connection, dtypes_infer=True).create_table(
                in_table, table_name="single_file", file_type=FileType.PARQUET
            )

    def test_rows_count_above_zero_without_files_fails_loudly(self):
        """A non-empty table with no data files is a broken staging, not an empty table."""
        manifest = dict(self.MANIFEST, rows_count=5)
        in_table = self._table_definition(manifest, table_dir="missing_data")
        connection = duckdb.connect()
        self.addCleanup(connection.close)

        with self.assertRaises(UserException):
            LocalTableCreator(connection, dtypes_infer=True).create_table(
                in_table, table_name="missing_data", file_type=FileType.PARQUET
            )

    def test_rows_count_zero_creates_empty_table(self):
        in_table = self._table_definition(dict(self.MANIFEST, rows_count=0), table_dir="zero_rows")
        connection = duckdb.connect()
        self.addCleanup(connection.close)

        LocalTableCreator(connection, dtypes_infer=True).create_table(
            in_table, table_name="zero_rows", file_type=FileType.PARQUET
        )

        self.assertEqual(connection.execute("SELECT count(*) FROM 'zero_rows'").fetchone()[0], 0)

    def test_column_name_with_quote_is_escaped(self):
        """A manifest column name must never be able to inject SQL."""
        manifest = {
            "id": "in.c-test.empty",
            "columns": ['evil" INTEGER); DROP TABLE victim; --'],
            "column_metadata": {'evil" INTEGER); DROP TABLE victim; --': []},
        }
        in_table = self._table_definition(manifest, table_dir="injection")
        connection = duckdb.connect()
        self.addCleanup(connection.close)
        connection.execute("CREATE TABLE victim (x INTEGER)")

        LocalTableCreator(connection, dtypes_infer=True).create_table(
            in_table, table_name="injection", file_type=FileType.PARQUET
        )

        self.assertEqual(connection.execute("SELECT count(*) FROM victim").fetchone()[0], 0)
        schema = [row[0] for row in connection.execute("DESCRIBE TABLE 'injection'").fetchall()]
        self.assertEqual(schema, ['evil" INTEGER); DROP TABLE victim; --'])

    def test_decimal_length_handling(self):
        """Lengths DuckDB cannot represent fall back to the default DECIMAL."""
        manifest = {
            "id": "in.c-test.empty",
            "columns": ["too_wide", "no_length", "lowercase_type"],
            "column_metadata": {
                "too_wide": [
                    {"key": "KBC.datatype.basetype", "value": "NUMERIC"},
                    {"key": "KBC.datatype.length", "value": "76,38"},
                ],
                "no_length": [{"key": "KBC.datatype.basetype", "value": "NUMERIC"}],
                "lowercase_type": [{"key": "KBC.datatype.basetype", "value": "integer"}],
            },
        }
        in_table = self._table_definition(manifest, table_dir="decimals")
        connection = duckdb.connect()
        self.addCleanup(connection.close)

        LocalTableCreator(connection, dtypes_infer=True).create_table(
            in_table, table_name="decimals", file_type=FileType.PARQUET
        )

        schema = {row[0]: row[1] for row in connection.execute("DESCRIBE TABLE 'decimals'").fetchall()}
        self.assertEqual(
            schema,
            {"too_wide": "DECIMAL(38,9)", "no_length": "DECIMAL(38,9)", "lowercase_type": "BIGINT"},
        )


class TestParquetInputsAsViews(unittest.TestCase):
    """With parquet_inputs_as_views on, Parquet inputs are views over read_parquet, not copied tables."""

    TYPED_MANIFEST = {
        "id": "in.c-test.typed",
        "columns": ["id", "name", "amount"],
        "column_metadata": {
            "id": [{"key": "KBC.datatype.basetype", "value": "INTEGER"}],
            "name": [{"key": "KBC.datatype.basetype", "value": "STRING"}],
            "amount": [{"key": "KBC.datatype.basetype", "value": "NUMERIC"}],
        },
    }
    UNTYPED_MANIFEST = {"id": "in.c-test.untyped", "columns": ["id", "name", "amount"], "column_metadata": {}}

    def _sliced_parquet_input(self, manifest: dict, table_dir: str, rows_count: int | None = None):
        data_dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, data_dir, True)
        tables_dir = data_dir / "in" / "tables"
        (tables_dir / table_dir).mkdir(parents=True)
        (data_dir / "out" / "tables").mkdir(parents=True)
        if rows_count is not None:
            manifest = dict(manifest, rows_count=rows_count)
        (tables_dir / f"{table_dir}.manifest").write_text(json.dumps(manifest))
        (data_dir / "config.json").write_text(json.dumps({"parameters": {}, "storage": {}}))
        if rows_count != 0:
            writer = duckdb.connect()
            # Two slices, with ids stored as DECIMAL(38,0) the way Snowflake exports INTEGER columns.
            for part, ids in (("part1", "(1), (2)"), ("part2", "(3)")):
                writer.execute(
                    f"COPY (SELECT CAST(i AS DECIMAL(38,0)) AS id, 'n' || i AS name, CAST(i * 1.5 AS DECIMAL(10,2)) "
                    f"AS amount FROM (VALUES {ids}) t(i)) "
                    f"TO '{tables_dir / table_dir}/{part}.parquet' (FORMAT PARQUET)"
                )
            writer.close()
        return CommonInterface(data_folder_path=str(data_dir)).get_input_tables_definitions()[0]

    def _load(self, in_table, table_name: str, as_views: bool, connection=None):
        if connection is None:
            connection = duckdb.connect()
            self.addCleanup(connection.close)
        result = LocalTableCreator(connection, dtypes_infer=True, parquet_as_views=as_views).create_table(
            in_table, table_name=table_name, file_type=FileType.PARQUET
        )
        return connection, result

    @staticmethod
    def _object_type(connection, name: str) -> str | None:
        if connection.execute("SELECT 1 FROM duckdb_views() WHERE view_name = ?", [name]).fetchone():
            return "view"
        if connection.execute("SELECT 1 FROM duckdb_tables() WHERE table_name = ?", [name]).fetchone():
            return "table"
        return None

    @staticmethod
    def _schema(connection, name: str) -> dict:
        return {row[0]: row[1] for row in connection.execute(f"DESCRIBE '{name}'").fetchall()}

    def test_casting_path_creates_view_with_bigint_cast(self):
        in_table = self._sliced_parquet_input(self.TYPED_MANIFEST, "typed")
        connection, result = self._load(in_table, "typed", as_views=True)

        self.assertTrue(result.is_view)
        self.assertEqual(self._object_type(connection, "typed"), "view")
        self.assertEqual(self._schema(connection, "typed")["id"], "BIGINT")
        self.assertEqual(
            connection.execute("SELECT id, name FROM typed ORDER BY id").fetchall(),
            [(1, "n1"), (2, "n2"), (3, "n3")],
        )

    def test_non_casting_path_creates_view_with_parquet_types(self):
        in_table = self._sliced_parquet_input(self.UNTYPED_MANIFEST, "untyped")
        connection, result = self._load(in_table, "untyped", as_views=True)

        self.assertTrue(result.is_view)
        self.assertEqual(self._object_type(connection, "untyped"), "view")
        self.assertEqual(self._schema(connection, "untyped")["id"], "DECIMAL(38,0)")
        self.assertEqual(connection.execute("SELECT count(*) FROM untyped").fetchone()[0], 3)

    def test_empty_input_stays_table_built_from_manifest(self):
        in_table = self._sliced_parquet_input(self.TYPED_MANIFEST, "empty", rows_count=0)
        connection, result = self._load(in_table, "empty", as_views=True)

        self.assertFalse(result.is_view)
        self.assertEqual(self._object_type(connection, "empty"), "table")
        self.assertEqual(self._schema(connection, "empty")["id"], "BIGINT")
        self.assertEqual(connection.execute("SELECT count(*) FROM empty").fetchone()[0], 0)

    def test_flag_off_keeps_copied_table(self):
        in_table = self._sliced_parquet_input(self.TYPED_MANIFEST, "typed")
        connection, result = self._load(in_table, "typed", as_views=False)

        self.assertFalse(result.is_view)
        self.assertEqual(self._object_type(connection, "typed"), "table")

    def test_view_mode_matches_table_mode(self):
        for manifest, name in ((self.TYPED_MANIFEST, "typed"), (self.UNTYPED_MANIFEST, "untyped")):
            with self.subTest(name):
                in_table = self._sliced_parquet_input(manifest, name)
                table_conn, _ = self._load(in_table, name, as_views=False)
                view_conn, _ = self._load(in_table, name, as_views=True)

                self.assertEqual(self._schema(view_conn, name), self._schema(table_conn, name))
                query = f"SELECT * FROM '{name}' ORDER BY ALL"
                self.assertEqual(view_conn.execute(query).fetchall(), table_conn.execute(query).fetchall())

    def test_view_is_readable_from_worker_thread_cursor(self):
        """Scripts run on worker threads, each with its own cursor (query_orchestrator)."""
        in_table = self._sliced_parquet_input(self.TYPED_MANIFEST, "typed")
        connection, _ = self._load(in_table, "typed", as_views=True)
        counts = []

        def worker():
            cursor = connection.cursor()
            try:
                counts.append(cursor.execute("SELECT count(*) FROM typed").fetchone()[0])
            finally:
                cursor.close()

        thread = threading.Thread(target=worker)
        thread.start()
        thread.join()
        self.assertEqual(counts, [3])

    def test_switching_the_flag_replaces_an_object_left_by_an_earlier_run(self):
        """A database carried over from an earlier run (in/files/.duck.db) may hold the input as the other type."""
        in_table = self._sliced_parquet_input(self.TYPED_MANIFEST, "typed")
        connection, _ = self._load(in_table, "typed", as_views=False)

        _, result = self._load(in_table, "typed", as_views=True, connection=connection)
        self.assertTrue(result.is_view)
        self.assertEqual(self._object_type(connection, "typed"), "view")

        _, result = self._load(in_table, "typed", as_views=False, connection=connection)
        self.assertFalse(result.is_view)
        self.assertEqual(self._object_type(connection, "typed"), "table")
        self.assertEqual(connection.execute("SELECT count(*) FROM typed").fetchone()[0], 3)

    def test_empty_input_replaces_a_view_left_by_an_earlier_run(self):
        full = self._sliced_parquet_input(self.TYPED_MANIFEST, "typed")
        connection, _ = self._load(full, "typed", as_views=True)

        empty = self._sliced_parquet_input(self.TYPED_MANIFEST, "typed", rows_count=0)
        _, result = self._load(empty, "typed", as_views=True, connection=connection)

        self.assertFalse(result.is_view)
        self.assertEqual(self._object_type(connection, "typed"), "table")
        self.assertEqual(connection.execute("SELECT count(*) FROM typed").fetchone()[0], 0)

    def test_object_left_by_an_earlier_run_is_found_in_any_case(self):
        in_table = self._sliced_parquet_input(self.TYPED_MANIFEST, "typed")
        connection = duckdb.connect()
        self.addCleanup(connection.close)
        connection.execute('CREATE TABLE "TYPED" AS SELECT 1 AS id')

        _, result = self._load(in_table, "typed", as_views=True, connection=connection)

        self.assertTrue(result.is_view)
        self.assertEqual(self._object_type(connection, "typed"), "view")
